"use client";

/**
 * LabWorkbench — the Laboratorio's two work pages, drawn from invented data.
 *
 * Renders, by `mode`:
 *   "team"    — one sample of matches (one or more seasons, a preset or a
 *               hand-picked list, home / away), always read against the 20
 *               clubs of La Liga in the same seasons: ranks, percentiles,
 *               crests on the scatters.
 *   "compare" — sample A against sample B, same controls for each, plus the
 *               ready-made comparisons; dumbbells, deltas, A / B dots.
 * Then a sticky strip (the sample in one line + the six chapter tabs), and
 * each chapter as the three bands of md/DATA_LAB.md §2.1: Cuánto (figures),
 * Dónde (pitches), Cómo (breakdowns). Every block carries its DATA_LAB number.
 * Props: `mode`, `initialChapter` (optional; the render check of every chapter).
 * Data:  `lib/lab/demo.ts` (invented, deterministic) summed in the browser
 *        per sample (`sumTotals`), the DATA_LAB §5.2 export model.
 *
 * Review of 13 Nov 2026 (the author): the page that mixed both modes behind
 * a "La Liga / Otra muestra" switch is split in two, reached from the
 * Laboratorio landing; a sample can span seasons (a coach who crosses a
 * summer); the sample controls no longer stick to the top (they hid what
 * their own menus opened): one thin strip with the sample and the chapters
 * sticks under the docked nav instead.
 *
 * Deviations, all deliberate for a layout demo: copy inline and in
 * `lib/lab/metrics.ts` instead of `lib/labels.ts`; no URL state; the
 * game-state filter is not in the bar (decision Q5); pass flow, pass network,
 * shot map and the sequence drill-down are marked as pending blocks.
 */

import Link from "next/link";
import { useMemo, useRef, useState, type ReactNode } from "react";

import { dec, num, pct, signed } from "@/lib/format";
import { sequenceKind } from "@/lib/labels";
import {
  COMPARISON_PRESETS, describeSample, LEAGUE_DOTS, LEAGUE_STATE_SHARE, LEAGUE_VENUE, PLAY_TYPES, presetOptions, REGAIN_EDGES,
  resolveSample, SEASONS, seasonLabel, selectionMatches, SP_TYPES, STATES, sumTotals, withSeasons,
  type LabMatch, type SampleSpec, type StateKey, type Totals, type Venue,
} from "@/lib/lab/demo";
import {
  CHANNEL_LABEL, CHAPTERS, FINGERPRINT, METRIC, METRICS, rank, SP_LABEL, type Chapter,
} from "@/lib/lab/metrics";
import { DOCKED_NAV_HEIGHT, routes } from "@/lib/routes";

import {
  A_COLOR, B_COLOR, Bands, Block, BlockHeight, CornerBox, Figures, fmt, Histogram, LabContext, LanePitch,
  PhaseTable, Rows, SampleDot, Scatter, SeasonPath, SlotNetwork, Stacked, StateStrips, ThirdsPitch, useLab, ZoneCompare, type ZoneLayer,
} from "./LabParts";

const SMALL_SAMPLE = 5;

const sharesOf = (v: number[]) => {
  const s = v.reduce((a, b) => a + b, 0) || 1;
  return v.map((x) => (100 * x) / s);
};

export type LabMode = "team" | "compare";

const HEAD: Record<LabMode, { title: string; dek: string }> = {
  team: {
    title: "Análisis de un equipo",
    dek: "Elige una o varias temporadas y qué partidos leer. Cada cifra se compara con los 20 clubes de La Liga en esas mismas temporadas.",
  },
  compare: {
    title: "Comparar dos muestras",
    dek: "Dos tramos frente a frente, con los mismos controles: dos entrenadores, dos vueltas, en casa y fuera, dos temporadas.",
  },
};

// ─── the page ───────────────────────────────────────────────────────────────

export function LabWorkbench({ mode, initialChapter = "resumen" }: { mode: LabMode; initialChapter?: Chapter }) {
  const compare = mode === "compare";
  const [a, setA] = useState<SampleSpec>(compare ? COMPARISON_PRESETS[0].a : { seasons: SEASONS.map((x) => x.slug), preset: "all", venue: "all", picked: [] });
  const [b, setB] = useState<SampleSpec>(COMPARISON_PRESETS[0].b);
  const [chapter, setChapter] = useState<Chapter>(initialChapter);
  const panel = useRef<HTMLElement>(null);

  const msA = useMemo(() => resolveSample(a), [a]);
  const msB = useMemo(() => (compare ? resolveSample(b) : []), [b, compare]);
  const A = useMemo(() => sumTotals(msA), [msA]);
  const B = useMemo(() => (compare ? sumTotals(msB) : null), [msB, compare]);

  const applyPreset = (i: number) => {
    setA(COMPARISON_PRESETS[i].a);
    setB(COMPARISON_PRESETS[i].b);
  };
  const toPanel = () => panel.current?.scrollIntoView({ behavior: "smooth", block: "start" });
  const summary = compare
    ? `A: ${describeSample(a)} (${msA.length}) · B: ${describeSample(b)} (${msB.length})`
    : `Espanyol · ${describeSample(a)} · ${msA.length} partidos · contra La Liga`;

  return (
    <div className="flex flex-col gap-6">
      <header className="flex flex-col gap-3">
        <Link href={routes.labDemo()} className="self-start text-[14px] font-semibold text-team hover:underline">← Laboratorio</Link>
        <h1 className="text-[40px] leading-[1.05] font-semibold tracking-tight text-ink sm:text-[52px]">{HEAD[mode].title}</h1>
        <p className="max-w-[64ch] text-[17px] text-slate">{HEAD[mode].dek}</p>
        <p className="rounded-row bg-panel px-4 py-3 text-[14px] font-medium text-bad">
          Demostración de maqueta: todos los números son inventados y deterministas, no salen de la base de datos. Los otros 19 clubes también son ficticios en sus cifras.
        </p>
      </header>

      {/* ── sample panel (scrolls with the page) ───────────────────────── */}
      <section ref={panel} aria-label="Muestras" className="flex scroll-mt-[120px] flex-col gap-4 rounded-panel bg-spot p-4 sm:p-5">
        <SampleRow which={compare ? "A" : null} spec={a} onChange={setA} n={msA.length} />
        {compare && <SampleRow which="B" spec={b} onChange={setB} n={msB.length} />}
        {compare ? (
          <div className="flex flex-wrap items-center gap-2 border-t border-spot-line/40 pt-3">
            <span className="text-[13px] text-spot-text">Comparaciones listas:</span>
            {COMPARISON_PRESETS.map((p, i) => (
              <button key={p.label} type="button" onClick={() => applyPreset(i)}
                className="rounded-pill bg-white px-3 py-1 text-[13px] font-semibold text-team hover:bg-spot-deep">
                {p.label}
              </button>
            ))}
          </div>
        ) : (
          <p className="border-t border-spot-line/40 pt-3 text-[13px] text-spot-text">
            Referencia: los 20 clubes de La Liga en {a.seasons.map(seasonLabel).join(" y ")}, sobre todos sus partidos de esas temporadas. Pasa el ratón por el nombre de una métrica para ver su definición.
          </p>
        )}
      </section>

      {!A || (compare && !B) ? (
        <p className="rounded-panel bg-panel p-6 text-[15px] text-slate">La muestra está vacía: elige al menos un partido.</p>
      ) : (
        <LabContext.Provider value={{ compare, A, B, smallA: msA.length < SMALL_SAMPLE, smallB: msB.length < SMALL_SAMPLE }}>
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

          <ChapterHead chapter={chapter} ranked={!compare && msA.length >= SMALL_SAMPLE} reading={reading(chapter, A, B, msA.length < SMALL_SAMPLE)} compareLine={compare ? `A: ${describeSample(a)} · B: ${describeSample(b)}` : `${describeSample(a)} · contra los 20 clubes de La Liga`} />

          {chapter === "resumen" && <Resumen msA={msA} msB={msB} onJump={setChapter} />}
          {chapter === "posesion" && <Posesion msA={msA} msB={msB} />}
          {chapter === "defensa" && <Defensa />}
          {chapter === "transicion" && <Transicion />}
          {chapter === "balon" && <BalonParado />}
          {chapter === "marcador" && <Marcador msA={msA} msB={msB} />}
        </LabContext.Provider>
      )}
    </div>
  );
}

// ─── sample bar row ─────────────────────────────────────────────────────────

const pill = (on: boolean) =>
  `rounded-pill px-3 py-1.5 text-[13px] font-semibold ${on ? "bg-team text-white" : "text-team hover:bg-spot"}`;

function SampleRow({ which, spec, onChange, n }: { which: "A" | "B" | null; spec: SampleSpec; onChange: (s: SampleSpec) => void; n: number }) {
  const options = presetOptions(spec.seasons);
  const pool = selectionMatches(spec.seasons);
  const [hidden, setHidden] = useState<string[]>([]);
  const name = which ? ` de la muestra ${which}` : "";
  const selectCls = "cursor-pointer appearance-none rounded-pill bg-white py-2 pr-8 pl-4 text-[14px] font-semibold text-ink hover:bg-spot-deep";
  const toggleSeason = (slug: string) => {
    const next = spec.seasons.includes(slug) ? spec.seasons.filter((x) => x !== slug) : [...spec.seasons, slug];
    if (next.length) onChange(withSeasons(spec, next));
  };
  const setPicked = (ids: string[]) => onChange({ ...spec, picked: ids });
  return (
    <div className="flex flex-col gap-2.5">
      <div className="flex flex-wrap items-center gap-2">
        {which && <SampleDot which={which} />}
        <span className="rounded-pill bg-white px-4 py-2 text-[14px] font-semibold text-ink" title="Solo el Espanyol en la v1 (decisión Q1)">Espanyol</span>
        <div className="flex gap-1 rounded-pill bg-spot-deep p-1" role="group" aria-label={`Temporadas${name}`}>
          {SEASONS.map((x) => {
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
            onChange={(e) => onChange({ ...spec, preset: e.target.value, picked: e.target.value === "custom" ? pool.map((m) => m.id) : [] })}>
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
          {n} partidos · {num(n * 94)} min
          {n > 0 && n < SMALL_SAMPLE && <span className="ml-2 rounded-pill bg-white px-2 py-0.5 text-[12px] font-semibold text-fair">muestra pequeña: sin colores de veredicto</span>}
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

// ─── chapter head and templated reading ─────────────────────────────────────

function ChapterHead({ chapter, reading, compareLine, ranked }: { chapter: Chapter; reading: string; compareLine: string; ranked: boolean }) {
  const c = CHAPTERS.find((x) => x.key === chapter)!;
  return (
    <div className="flex flex-col gap-2">
      <h2 className="text-[30px] font-semibold text-ink">{c.question}</h2>
      <p className="text-[13px] text-slate">{compareLine}</p>
      <p className="max-w-[80ch] rounded-row bg-white px-4 py-3 text-[16px] text-ink shadow-[var(--shadow-raised)]">
        {reading}
        <span className="mt-1 block text-[12px] text-slate">
          {ranked && "Entre paréntesis, su puesto entre los 20 clubes (1.º = el mejor, o el que más en un rasgo de estilo). "}
          Lectura generada con plantilla, solo con cifras de esta pantalla (decisión Q6).
        </span>
      </p>
    </div>
  );
}

const v = (key: string, t: Totals) => METRIC[key].get(t);
const f = (key: string, t: Totals) => fmt(METRIC[key].unit, v(key, t));

function reading(chapter: Chapter, A: Totals, B: Totals | null, small: boolean): string {
  // Review of 16 Nov 2026: every figure carries its league position in
  // brackets ("45,7 % (16.º)"); none below the sample floor, as elsewhere.
  const p = (key: string) => {
    const r = small ? null : rank(METRIC[key], v(key, A));
    return r === null ? "" : ` (${r}.º)`;
  };
  const fr = (key: string) => `${f(key, A)}${p(key)}`;
  const vs = (key: string) => {
    if (!B) return "";
    const a = v(key, A);
    const b = v(key, B);
    if (a === null || b === null) return "";
    return `${METRIC[key].label}: ${f(key, A)} en A frente a ${f(key, B)} en B. `;
  };
  switch (chapter) {
    case "resumen": {
      if (B) return vs("pts_pm") + vs("xp_pm") + vs("xgd_pm");
      const d = v("pts_minus_xp", A) ?? 0;
      return `${fr("pts_pm")} puntos por partido con ${fr("xp_pm")} de xP: suma ${d >= 0 ? "más" : "menos"} de lo que merecen sus ocasiones (${signed(d, 2)} por partido), con un xGD de ${fr("xgd_pm")} por partido.`;
    }
    case "posesion": {
      if (B) return vs("possession") + vs("direct_speed") + vs("passes_per_op");
      const ch = sharesOf(A.entryCh);
      const top = ch.indexOf(Math.max(...ch));
      return `Tiene el balón el ${fr("possession")} del tiempo, da ${fr("passes_per_op")} pases por posesión en juego abierto y avanza a ${fr("direct_speed")} hacia la portería; su inclinación del campo es del ${fr("field_tilt")}. Entra al último tercio sobre todo por ${CHANNEL_LABEL[top].toLowerCase()} (${pct(ch[top], 0)} de las entradas).`;
    }
    case "defensa": {
      if (B) return vs("def_line") + vs("ppda") + vs("xga_pm");
      return `Defiende con sus acciones a ${fr("def_line")} de su portería y sus centrales a ${fr("cb_line")}; PPDA de ${fr("ppda")} y ${fr("xga_pm")} xG en contra por partido.`;
    }
    case "transicion": {
      if (B) return vs("regain_secs") + vs("counterpress_share") + vs("counters_pm");
      return `Tras perder el balón tarda una mediana de ${fr("regain_secs")} en recuperarlo y lo recupera en 5 s el ${fr("counterpress_share")} de las veces. Lanza ${fr("counters_pm")} contraataques por partido.`;
    }
    case "balon": {
      if (B) return vs("sp_xg_pm") + vs("sp_xg_ag_pm");
      const net = (v("sp_xg_pm", A) ?? 0) - (v("sp_xg_ag_pm", A) ?? 0);
      return `${fr("sp_xg_pm")} xG por partido a balón parado a favor y ${fr("sp_xg_ag_pm")} en contra: saldo de ${signed(net, 2)} por partido. Es el ${fr("sp_share")} de todo su xG.`;
    }
    case "marcador": {
      if (B) return vs("time_winning") + vs("leads_kept") + vs("deficits_recovered");
      return `Pasa el ${fr("time_winning")} de los minutos ganando y el ${fr("time_losing")} perdiendo. Convierte en victoria el ${fr("leads_kept")} de sus ventajas y puntúa en el ${fr("deficits_recovered")} de los partidos en que va por detrás.`;
    }
  }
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

function Pending({ id, title, text }: { id: string; title: string; text: string }) {
  return (
    <Block id={id} title={title}>
      <div className="rounded-row border-2 border-dashed border-chalk px-5 py-8 text-center text-[14px] text-slate">{text}</div>
    </Block>
  );
}

// ─── Resumen ────────────────────────────────────────────────────────────────

function Resumen({ msA, msB, onJump }: { msA: LabMatch[]; msB: LabMatch[]; onJump: (c: Chapter) => void }) {
  const { A, B, compare } = useLab();
  const xgPt = (t: Totals) => ({ x: t.xg / t.matches, y: t.xga / t.matches });

  return (
    <div className="flex flex-col gap-5">
      <Band title="Cuánto">
        <Block id="0.1" title="Resultados frente a lo esperado" dek="Lo que ha sumado y lo que merecían sus ocasiones.">
          <Figures keys={["pts_pm", "xp_pm", "pts_minus_xp", "xgd_pm", "gd_minus_xgd"]} />
        </Block>
        <Block id="0.2" title="El camino de la temporada" spot
          dek={compare
            ? "Cada muestra, partido a partido desde su primer partido: los puntos por partido que lleva hasta la fecha y los que merecían sus ocasiones."
            : "Los puntos que va sumando, partido a partido, frente a los que merecían sus ocasiones (xP) y frente al ritmo medio de la liga."}>
          <SeasonPath a={msA} b={msB} />
        </Block>
      </Band>

      <Band title="Cómo">
        <div className="grid gap-5 lg:grid-cols-2">
          <Block id="0.3" title="Huella de estilo" dek="Dos métricas por fase del juego: posesión, defensa, transición, balón parado.">
            <Rows keys={FINGERPRINT} legend />
          </Block>
          <Block id="0.5" className="flex flex-col" title="Entre los 20 clubes" dek="xG a favor y en contra por partido. Arriba a la derecha, mejor.">
            <Scatter title="xG a favor y en contra" league={LEAGUE_DOTS.map((d) => ({ x: d.xg, y: d.xga, club: d.club }))} a={xgPt(A)} b={B ? xgPt(B) : null}
              xLabel="xG a favor por partido" yLabel="xG en contra (invertido)" xFmt={(x) => dec(x, 2)} yFmt={(y) => dec(y, 2)} invertY crests={!compare}
              quadrants={["Defiende bien, ataca poco", "Domina", "Sufre", "Partidos abiertos"]} />
          </Block>
        </div>
        {compare && B && <Differences onJump={onJump} />}
        <Block id="0.6" title="En casa y fuera" dek={compare
          ? "A, B y la diferencia en cada campo. La diferencia va en verde si A mejora y en rojo si empeora."
          : "Cada cifra junto a la media de la liga en ese campo: verde por encima, rojo por debajo, ámbar en la media."}>
          <HomeAway />
        </Block>
      </Band>
    </div>
  );
}

/** Block 0.4: the metrics that moved most, in league-spread units. */
function Differences({ onJump }: { onJump: (c: Chapter) => void }) {
  const { A, B } = useLab();
  if (!B) return null;
  const rows = METRICS.filter((m) => m.chapter !== "resumen")
    .map((m) => {
      const a = m.get(A);
      const b = m.get(B);
      return { m, a, b, z: a === null || b === null ? 0 : (a - b) / m.league[1] };
    })
    .sort((x, y) => Math.abs(y.z) - Math.abs(x.z))
    .slice(0, 8);
  const chapterLabel = (c: Chapter) => CHAPTERS.find((x) => x.key === c)!.label;
  return (
    <Block id="0.4" title="Dónde está la diferencia" dek="Las ocho métricas que más cambian de B a A, medidas en desviaciones de la liga. Cada fila lleva a su capítulo.">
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
                  <svg viewBox="-3 0 6 2" className="h-2 w-full" aria-hidden="true">
                    <line x1="0" y1="0" x2="0" y2="2" stroke="var(--color-chalk)" strokeWidth="0.05" />
                    <rect x={Math.min(0, Math.max(-3, z))} y="0.4" width={Math.min(3, Math.abs(z))} height="1.2" rx="0.3"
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

type Verdict = "good" | "fair" | "bad" | null;
const VERDICT_TEXT: Record<Exclude<Verdict, null>, string> = { good: "var(--color-good)", fair: "var(--color-fair)", bad: "var(--color-bad)" };
const verdictOf = (d: number | null, band = 0.15): Verdict => (d === null ? null : d > band ? "good" : d < -band ? "bad" : "fair");

/** Block 0.6 as a table, in the set-piece table's format (review of 16 Nov 2026: cleaner than the card matrix). */
function HomeAway() {
  const { A, B, smallA } = useLab();
  const side = (t: Totals) => ({
    home: { m: t.homeM, pts: t.homeM ? t.homePts / t.homeM : null, xgd: t.homeM ? t.homeXgd / t.homeM : null },
    away: { m: t.awayM, pts: t.awayM ? t.awayPts / t.awayM : null, xgd: t.awayM ? t.awayXgd / t.awayM : null },
  });
  const a = side(A);
  const b = B ? side(B) : null;
  const diff = (s: ReturnType<typeof side>, k: "pts" | "xgd") => (s.home[k] === null || s.away[k] === null ? null : s.home[k]! - s.away[k]!);
  const f2 = (x: number | null) => (x === null ? "—" : dec(x, 2));
  const s2 = (x: number | null) => (x === null ? "—" : signed(x, 2));

  const n0 = (x: number | null) => (x === null ? "—" : num(x));
  const lg = LEAGUE_VENUE;

  // One row per metric; three venue groups (home, away, the gap). Each cell
  // carries the sample's value, the league reference (team analysis) or B.
  type Cell = { a: number | null; b: number | null; ref: number | null; judge: boolean };
  type Row = { label: string; fmt: (x: number | null) => string; cells: [Cell, Cell, Cell] };
  const rows: Row[] = [
    { label: "Partidos", fmt: n0, cells: [
      { a: a.home.m, b: b?.home.m ?? null, ref: null, judge: false },
      { a: a.away.m, b: b?.away.m ?? null, ref: null, judge: false },
      { a: null, b: null, ref: null, judge: false },
    ] },
    { label: "Puntos por partido", fmt: f2, cells: [
      { a: a.home.pts, b: b?.home.pts ?? null, ref: lg.home.pts, judge: true },
      { a: a.away.pts, b: b?.away.pts ?? null, ref: lg.away.pts, judge: true },
      { a: diff(a, "pts"), b: b ? diff(b, "pts") : null, ref: lg.home.pts - lg.away.pts, judge: false },
    ] },
    { label: "xGD por partido", fmt: s2, cells: [
      { a: a.home.xgd, b: b?.home.xgd ?? null, ref: lg.home.xgd, judge: true },
      { a: a.away.xgd, b: b?.away.xgd ?? null, ref: lg.away.xgd, judge: true },
      { a: diff(a, "xgd"), b: b ? diff(b, "xgd") : null, ref: lg.home.xgd - lg.away.xgd, judge: false },
    ] },
  ];
  const groups = ["En casa", "Fuera", "Casa − fuera"];
  const sub = b ? ["A", "B", "Dif."] : ["Espanyol", "Liga"];
  const textOf = (v: Verdict) => (v ? VERDICT_TEXT[v] : undefined);

  return (
    <div className="overflow-x-auto">
      <table className="w-full min-w-[620px] text-[14px]">
        <thead className="text-slate">
          <tr>
            <th className="pb-1 text-left font-medium" />
            {groups.map((g) => <th key={g} colSpan={sub.length} className="pb-1 pl-6 text-center font-medium text-ink"><span className="block border-b border-chalk pb-1">{g}</span></th>)}
          </tr>
          <tr className="text-[12px]">
            <th className="pb-2 text-left font-medium" />
            {groups.flatMap((g) => sub.map((h) => (
              <th key={`${g}${h}`} className="pb-2 text-right font-medium" style={h === "A" ? { color: A_COLOR } : undefined}>{h}</th>
            )))}
          </tr>
        </thead>
        <tbody>
          {rows.map((r) => (
            <tr key={r.label} className="border-t border-chalk">
              <td className="py-2 text-ink">{r.label}</td>
              {r.cells.flatMap((c, i) => {
                if (b) {
                  const d = c.a === null || c.b === null ? null : c.a - c.b;
                  const v: Verdict = c.judge ? verdictOf(d) : null;
                  return [
                    <td key={`${i}a`} className="py-2 text-right font-semibold" style={{ color: A_COLOR }}>{r.fmt(c.a)}</td>,
                    <td key={`${i}b`} className="py-2 text-right text-slate">{r.fmt(c.b)}</td>,
                    <td key={`${i}d`} className="py-2 text-right" style={{ color: textOf(v) ?? "var(--color-slate)" }}>
                      {d === null ? "—" : r.label === "Partidos" ? signed(d, 0) : signed(d, 2)}
                    </td>,
                  ];
                }
                const v: Verdict = c.judge && !smallA && c.a !== null && c.ref !== null ? verdictOf(c.a - c.ref) : null;
                return [
                  <td key={`${i}a`} className="py-2 text-right font-semibold" style={{ color: textOf(v) ?? "var(--color-ink)" }}>{r.fmt(c.a)}</td>,
                  <td key={`${i}r`} className="py-2 text-right text-slate">{r.fmt(c.ref)}</td>,
                ];
              })}
            </tr>
          ))}
        </tbody>
      </table>
    </div>
  );
}

// ─── Posesión ───────────────────────────────────────────────────────────────

function Posesion({ msA, msB }: { msA: LabMatch[]; msB: LabMatch[] }) {
  const { A, B } = useLab();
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

  return (
    <div className="flex flex-col gap-5">
      <Band title="Cuánto">
        <Block id="1.1" title="Volumen y ritmo" dek="Cuánto tiene el balón y a qué velocidad lo mueve.">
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
        <Block id="1.3" title="Detalle del pase">
          <Rows keys={["pass_completion", "median_pass_len", "long_share", "switches_pm", "prog_pm", "crosses_pm"]} />
        </Block>
      </div>

      <SubHead title="B · Dónde" dek="En qué zonas juega el balón." />
      <Block id="1.4" title="Origen de los pases en juego abierto" dek="Parte de los pases de la muestra que salen de cada una de las 30 zonas, con los totales por tercio y por carril. Filtra por tipo de pase para ver de dónde sale cada uno.">
        <ZoneCompare title="Origen de los pases" a={A.zPass} b={B?.zPass} layers={passLayers} allNoun="los pases" />
      </Block>
      <div className="grid gap-5 lg:grid-cols-2">
        <Pending id="1.5" title="Flujos de pase" text="Pendiente de definir juntos: una flecha por zona con la dirección y longitud media de los pases que salen de ella." />
        <Block id="1.6" title="Red de pases de la muestra" dek="Por puesto de la alineación, no por jugador: la estructura del equipo y cuánto cambia de un partido a otro.">
          <SlotNetwork a={msA} b={B ? msB : undefined} />
        </Block>
      </div>

      <SubHead title="C · Progresión y entrada" dek="Cómo sale desde atrás y cómo llega arriba." />
      <div className="grid gap-5 lg:grid-cols-2">
        <Block id="1.7" title="Salida desde el tercio propio" dek="De cada 100 posesiones que empiezan en el tercio propio, cuántas llegan a cada línea.">
          <ThirdsPitch a={A.buildup} b={B?.buildup} />
          <div className="mt-5"><Rows keys={["buildup_reach_f3", "buildup_shot"]} /></div>
        </Block>
        <Block id="1.8" title="Por dónde progresa la salida" dek="Carril por el que la salida cruza cada línea (35 m y 70 m). El ataque sube; la banda derecha, a la derecha.">
          {/* Review of 16 Nov 2026: one above the other, each the card's full width. */}
          <div className="flex flex-col gap-6">
            <LanePitch title="Al tercio medio (x = 35 m)" line={35} from={31} to={56} className="max-w-none" a={sharesOf(A.buildMidCh)} b={B ? sharesOf(B.buildMidCh) : undefined} />
            <LanePitch title="Al último tercio (x = 70 m)" line={70} from={66} to={91} className="max-w-none" a={sharesOf(A.buildF3Ch)} b={B ? sharesOf(B.buildF3Ch) : undefined} />
          </div>
        </Block>
      </div>
      <Block id="1.9" title="Cómo entra en el último tercio y en el área" dek="La acción que cruza la línea, y cuántas de esas entradas acaban en tiro. Un centro casi nunca entra en el último tercio (empieza dentro), así que cuenta como forma de entrar al área.">
        <div className="grid items-center gap-8 lg:grid-cols-2">
          <div className="flex flex-col gap-6">
            <Stacked title="Entradas al último tercio (x = 70 m)" partsA={ftMethod(A)} partsB={B ? ftMethod(B) : undefined}
              ratesA={ftShot(A)} ratesB={B ? ftShot(B) : undefined} rateLabel="A tiro" />
            <Stacked title="Entradas al área" partsA={boxMethod(A)} partsB={B ? boxMethod(B) : undefined}
              ratesA={boxShot(A)} ratesB={B ? boxShot(B) : undefined} rateLabel="A tiro" />
          </div>
          <LanePitch title="Carril de la entrada al último tercio" className="mx-auto max-w-[440px]"
            line={70} from={B ? 59 : 63} to={105} a={sharesOf(A.entryCh)} b={B ? sharesOf(B.entryCh) : undefined}
            inner={{ a: shotShare(A), b: B ? shotShare(B) : undefined }} innerLabel="Lleno, y la cifra bajo la línea: % de esas entradas que acaba en tiro" />
        </div>
      </Block>
      <Block id="1.10" title="Calidad de la entrada">
        <Rows keys={["ft_entries_pm", "entries_shot_share", "entries_xg", "entries_central", "box_entries_pm"]} columns={2} />
      </Block>

      <SubHead title="D · Directo o elaborado" dek="Cuánto tarda en llegar y con cuántos pases." />
      <div className="grid gap-5 lg:grid-cols-2">
        <Block id="1.11" title="Verticalidad">
          <Rows keys={["direct_speed", "regain_to_shot", "secs_to_box", "passes_per_op", "directness", "direct_long_share", "gk_short_share", "regain_forward"]} />
        </Block>
        <Block id="1.12" className="flex flex-col" title="Mapa de estilo" dek="Pases por posesión frente a velocidad directa, los 20 clubes.">
          <Scatter title="Directo o elaborado" league={LEAGUE_DOTS.map((d) => ({ x: d.ppp, y: d.dirSpeed, club: d.club }))} a={ppp(A)} b={B ? ppp(B) : null} crests={!B}
            xLabel="pases por posesión en juego abierto" yLabel="velocidad directa (m/s)" xFmt={(x) => dec(x, 1)} yFmt={(y) => dec(y, 2)}
            quadrants={["Directo", "Elaborado y rápido", "Lento", "Elaborado"]} />
        </Block>
      </div>

      <SubHead title="E · Cómo llega al tiro" dek="El tipo de jugada: una sola etiqueta por jugada, según cómo empieza y qué hace." />
      <Block id="1.13" title="Tiros y xG por tipo de jugada" dek="Cada tiro cuenta en el tipo de la jugada en la que sale; un rechace o una segunda jugada cuenta con la jugada que continúa. xG por tiro dice qué camino da mejores ocasiones.">
        <PhaseTable labels={PLAY_TYPES.map((p) => sequenceKind(p))} a={{ shots: A.playTypeShots, xg: A.playTypeXg, n: A.matches }} b={B ? { shots: B.playTypeShots, xg: B.playTypeXg, n: B.matches } : null} />
      </Block>
      <Pending id="1.14" title="Mapa de tiros de la muestra" text="El mapa de tiros que ya existe (MatchShots), con todos los tiros de la muestra y la leyenda como filtro por tipo de jugada. Con «Ver jugadas» se abre cada posesión (§4.8)." />
    </div>
  );
}

// ─── Defensa ────────────────────────────────────────────────────────────────

function Defensa() {
  const { A, B } = useLab();
  return (
    <div className="flex flex-col gap-5">
      <Band title="Cuánto">
        <Block id="2.1" title="Lo que concede y cómo presiona">
          <Figures keys={["xga_pm", "shots_ag_pm", "box_entries_ag_pm", "ppda", "def_line"]} />
        </Block>
      </Band>
      <Band title="Dónde">
        <Block id="2.2" title="Altura del bloque" dek="Sin tracking, la altura es dónde ocurren las acciones defensivas, no dónde está la línea de cuatro." spot>
          {/* Review of 16 Nov 2026: the per-match strip is gone; the heights and
              the zone map of the same actions side by side, the figures under. */}
          <div className="grid items-start gap-6 lg:grid-cols-2">
            <BlockHeight a={A} b={B} />
            <ZoneCompare title="Acciones defensivas" a={A.zDef} b={B?.zDef} allNoun="las acciones defensivas" />
          </div>
          <div className="mt-6 rounded-row bg-white p-4"><Rows keys={["def_line", "cb_line", "high_to_pm"]} columns={3} /></div>
        </Block>
        <Block id="2.3" title="Dónde recupera el balón" dek="Recuperaciones, intercepciones y entradas ganadas por zona.">
          <ZoneCompare title="Recuperaciones" a={A.zRecov} b={B?.zRecov} allNoun="las recuperaciones" />
        </Block>
      </Band>
      <Band title="Cómo">
        <div className="grid gap-5 lg:grid-cols-2">
          <Block id="2.4" title="Presión"><Rows keys={["ppda", "high_to_pm", "high_to_shots", "opp_build_ended"]} /></Block>
          <Block id="2.6" title="Duelos y área"><Rows keys={["aerial_rate", "tackle_rate", "clearances_pm", "box_def_pm"]} /></Block>
        </div>
        <Block id="2.5" title="Lo que permite al rival" dek="Los tiros del rival por tipo de jugada: el bloque 1.13 visto desde el otro lado.">
          <PhaseTable labels={PLAY_TYPES.map((p) => sequenceKind(p))} a={{ shots: A.oppPlayTypeShots, xg: A.oppPlayTypeXg, n: A.matches }} b={B ? { shots: B.oppPlayTypeShots, xg: B.oppPlayTypeXg, n: B.matches } : null} />
        </Block>
      </Band>
    </div>
  );
}

// ─── Transición ─────────────────────────────────────────────────────────────

function Transicion() {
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
        <Block id="3.1" title="Las dos transiciones">
          <Figures keys={["counters_pm", "counter_xg_pm", "regain_secs", "counterpress_share", "opp_xg_after_loss"]} />
        </Block>
      </Band>
      <Band title="Dónde y cómo">
        <div className="grid gap-5 lg:grid-cols-2">
          <Block id="3.2" title="Al ganar el balón" dek="Qué pasa en los 15 s siguientes a una recuperación (la ventana del contraataque).">
            <div className="flex flex-col gap-5">
              <Stacked title="En los 15 s siguientes" partsA={outcome(A)} partsB={B ? outcome(B) : undefined} />
              <ZoneCompare title="Dónde se recupera" a={A.zRecov} b={B?.zRecov} allNoun="las recuperaciones" />
              <Rows keys={["regain_forward", "regain_long_share", "counter_share", "regain_shot_15", "high_trans_pm"]} />
            </div>
          </Block>
          <Block id="3.3" title="Al perder el balón" dek="Cuánto tarda en recuperarlo y qué le cuesta.">
            <div className="flex flex-col gap-5">
              <Histogram title="Tiempo hasta recuperarlo (el primer tramo es la presión tras pérdida)" labels={regainLabels} a={A.regainBins} b={B?.regainBins} />
              <ZoneCompare title="Dónde se pierde" a={A.zLoss} b={B?.zLoss} allNoun="las pérdidas" />
              <Rows keys={["regain_secs", "counterpress_share", "loss_near_share", "opp_xg_after_loss"]} />
            </div>
          </Block>
        </div>
        <Pending id="3.4" title="Catálogo de contraataques" text="Los mejores contraataques de la muestra por xG, abiertos en el bloque de secuencias que ya existe (lista + pitch acción por acción)." />
      </Band>
    </div>
  );
}

// ─── Balón parado ───────────────────────────────────────────────────────────

function BalonParado() {
  const { A, B } = useLab();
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
        <Block id="4.1" title="El balance" dek="A favor y en contra; penaltis aparte del xG de estrategia.">
          <Figures keys={["sp_xg_pm", "sp_xg_ag_pm", "sp_share", "xg_per_100_corners", "xg_per_100_corners_ag"]} />
        </Block>
        <Block id="4.2" title="Por tipo de jugada" dek="El bloque de números: totales de la muestra. xG/100 es el xG por cada 100 lanzamientos.">
          <div className="flex flex-col gap-6">
            {table(A, <><SampleDot which="A" /> Muestra A</>)}
            {B && table(B, <><SampleDot which="B" /> Muestra B</>)}
          </div>
        </Block>
      </Band>
      <Band title="Dónde">
        <Block id="4.3" title="Córners: adónde va el balón" dek="Destino del envío, con tiros y xG que salen de cada destino.">
          <div className="grid gap-5 md:grid-cols-2">
            <CornerBox title="A favor (A)" counts={A.cornerFor} shots={A.cornerForShots} xg={A.cornerForXg} color={A_COLOR} />
            <CornerBox title="En contra (A)" counts={A.cornerAg} shots={A.cornerAgShots} xg={A.cornerAgXg} color="var(--color-rival)" />
            {B && <CornerBox title="A favor (B)" counts={B.cornerFor} shots={B.cornerForShots} xg={B.cornerForXg} color={B_COLOR} />}
            {B && <CornerBox title="En contra (B)" counts={B.cornerAg} shots={B.cornerAgShots} xg={B.cornerAgXg} color="var(--color-rival)" />}
          </div>
        </Block>
      </Band>
      <Band title="Cómo">
        <div className="grid gap-5 lg:grid-cols-2">
          <Block id="4.5" title="Segunda jugada"><Rows keys={["sp_second_xg"]} /></Block>
          <Pending id="4.4" title="Quién" text="Lanzadores (envíos, xA) y rematadores (tiros, xG, duelos aéreos en el área) de la muestra." />
        </div>
      </Band>
    </div>
  );
}

// ─── Marcador ───────────────────────────────────────────────────────────────

const STATE_LABEL: Record<StateKey, string> = { w: "Ganando", d: "Empatando", l: "Perdiendo" };

function Marcador({ msA, msB }: { msA: LabMatch[]; msB: LabMatch[] }) {
  const { A, B } = useLab();
  const timeParts = (t: Totals) => STATES.map((s) => ({ label: STATE_LABEL[s], value: t.st[s].min }));
  const per90 = (x: number, min: number) => (min ? (x * 90) / min : null);
  const stateRows: { label: string; get: (s: Totals["st"][StateKey]) => number | null; f: (x: number) => string }[] = [
    { label: "xG a favor / 90", get: (s) => per90(s.xg, s.min), f: (x) => dec(x, 2) },
    { label: "xG en contra / 90", get: (s) => per90(s.xga, s.min), f: (x) => dec(x, 2) },
    { label: "xGD / 90", get: (s) => per90(s.xg - s.xga, s.min), f: (x) => signed(x, 2) },
    { label: "Tiros / 90", get: (s) => per90(s.shots, s.min), f: (x) => dec(x, 1) },
    { label: "Posesión", get: (s) => (s.clockSec ? (100 * s.possSec) / s.clockSec : null), f: (x) => pct(x, 0) },
    { label: "Inclinación del campo", get: (s) => (s.tiltF + s.tiltA ? (100 * s.tiltF) / (s.tiltF + s.tiltA) : null), f: (x) => pct(x, 0) },
    { label: "PPDA", get: (s) => (s.ppdaA ? s.ppdaP / s.ppdaA : null), f: (x) => dec(x, 1) },
    { label: "Velocidad directa", get: (s) => (s.dirSec ? s.dirM / s.dirSec : null), f: (x) => `${dec(x, 2)} m/s` },
    { label: "Altura defensiva", get: (s) => (s.lineN ? s.lineSum / s.lineN : null), f: (x) => `${dec(x, 1)} m` },
  ];
  const cell = (t: Totals, s: StateKey, r: (typeof stateRows)[number]) => {
    const x = t.st[s].min >= 30 ? r.get(t.st[s]) : null;
    return x === null ? "—" : r.f(x);
  };
  return (
    <div className="flex flex-col gap-5">
      <Band title="Cuánto">
        <Block id="5.1" title="Tiempo en cada marcador" dek={`Por reloj. Media de la liga (inventada): ganando ${pct(100 * LEAGUE_STATE_SHARE.w, 0)}, empatando ${pct(100 * LEAGUE_STATE_SHARE.d, 0)}, perdiendo ${pct(100 * LEAGUE_STATE_SHARE.l, 0)}.`}>
          <Stacked title="Minutos ganando · empatando · perdiendo" partsA={timeParts(A)} partsB={B ? timeParts(B) : undefined} />
        </Block>
        <Block id="5.3" title="Mantener y remontar">
          <Figures keys={["leads_kept", "pts_dropped_lead", "deficits_recovered", "pts_gained_deficit", "lead_minutes"]} />
        </Block>
      </Band>
      <Band title="Cómo">
        <Block id="5.2" title="El equipo según el marcador" dek="Cada cifra, solo con los minutos jugados en ese marcador (por 90 de ese estado). Con menos de 30 minutos en un estado, la celda queda vacía." spot>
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
                        <span style={{ color: A_COLOR }}>{cell(A, s, r)}</span>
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
          <Block id="5.4" title="La historia de cada partido" dek="Cada partido como una barra de 90 minutos coloreada por marcador.">
            <div className="flex flex-col gap-4">
              {B && <p className="flex items-center gap-2 text-[13px] text-slate"><SampleDot which="A" /> Muestra A</p>}
              <StateStrips matches={msA} />
              {B && <p className="flex items-center gap-2 text-[13px] text-slate"><SampleDot which="B" /> Muestra B</p>}
              {B && <StateStrips matches={msB} />}
            </div>
          </Block>
          <div className="flex flex-col gap-5">
            <Block id="5.5" title="Cuándo llegan los goles" dek="Goles y xG por tramo de 15 minutos.">
              <div className="flex flex-col gap-5">
                <Bands title={B ? "Muestra A" : "Goles y xG"} gf={A.goalBandsF} ga={A.goalBandsA} xf={A.xgBandsF} xa={A.xgBandsA} />
                {B && <Bands title="Muestra B" gf={B.goalBandsF} ga={B.goalBandsA} xf={B.xgBandsF} xa={B.xgBandsA} />}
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
                <p className="text-[12px] text-slate">Solo se mostrará con tiempo suficiente para leerlo.</p>
              </dl>
            </Block>
          </div>
        </div>
      </Band>
    </div>
  );
}
