"use client";

/**
 * GameStates — the Marcador chapter's charts (md/DATA_LAB.md §4.5, §8.5).
 *
 * Renders: `StateShift` (5.7, one row per trait, a dot per scoreline, and
 * since 1 Jan 2027 its zone where the figure tells clubs apart),
 * `MinuteAreas` (5.8, % of matches ahead / level / behind at each minute),
 * `FirstGoal` (5.9, who scores first → the result, with the keyboard and the
 * readout of the phase flow), `ShotsByState` (5.10,
 * tipo de jugada of the shots at each scoreline) and `DefenceByState` (5.11,
 * where it defends and recovers at each scoreline, and how much in its own box).
 * Props: the sample's sums (`Totals`) or its matches; B only in a comparison.
 * Data:  `lib/lab/data.ts` (teams/{team}/lab.json); the league marks are the same
 *        sums over every club (`League.all`, `aheadAt`, `firstGoal`).
 *
 * Colour: green / amber / red are the scoreline here (ahead / level /
 * behind), as in the match strips of 5.4. Pitches and bars that count the
 * team's own actions stay in the sample's ink, so a colour never says both.
 * Every state is also named in text: never colour alone.
 */

import { Fragment, useRef, useState, type KeyboardEvent, type PointerEvent } from "react";

import { Pitch } from "@/components/viz/Pitch";
import { dec, pct } from "@/lib/format";
import { sequenceKind } from "@/lib/labels";
import {
  PLAY_TYPES, stateAt, STATES, type LabMatch, type StateKey, type StateTotals, type Totals,
} from "@/lib/lab/data";
import { isNoisy, METRIC, STATE_FLOOR_MIN, STATE_HIDE_MIN, STATE_LABEL, STATE_TRAITS, stateKey, type StateTrait } from "@/lib/lab/metrics";
import { projectRect, zoneRect, ZONE_IDS } from "@/lib/viz/pitch";
import { heatOpacity } from "@/lib/viz/scale";

import { A_COLOR, B_COLOR, fmt, SampleDot, STATE_FILL, useLab, useReading } from "./LabParts";
import { StatTable } from "./StatTable";
import { ZoneText } from "./Zones";

const sum = (xs: number[]) => xs.reduce((a, b) => a + b, 0);
const per90 = (v: number, s: StateTotals) => (s.min >= STATE_HIDE_MIN ? (v * 90) / s.min : null);

function StateDot({ s }: { s: StateKey }) {
  return <span aria-hidden="true" className="inline-block h-2.5 w-2.5 shrink-0 rounded-full" style={{ background: STATE_FILL[s] }} />;
}

/** "Ganando · 764 min", with the short-sample flag. */
function StateHead({ s, t }: { s: StateKey; t: Totals }) {
  const min = t.st[s].min;
  return (
    <span className="inline-flex flex-wrap items-center gap-x-1.5">
      <StateDot s={s} />
      <span className="font-semibold text-ink">{STATE_LABEL[s]}</span>
      <span className="text-slate">{dec(min, 0)} min{min < STATE_FLOOR_MIN ? " · muestra pequeña" : ""}</span>
    </span>
  );
}

// ─── 5.7 what changes with the scoreline ────────────────────────────────────

/** Each track's range; it grows if a sample falls outside. */
const RANGE: Record<string, [number, number]> = {
  xgd: [-1, 1], shots: [6, 18], start: [34, 50], long: [6, 20], final: [48, 74], height: [28, 46],
};

/** Reading order of the scoreline, the same as the rest of the chapter. */
const ORDER = STATES;

function TraitTrack({ trait, t, lo, hi, league }: { trait: StateTrait; t: Totals; lo: number; hi: number; /** The league's means, on the last track. */ league: StateMeans | null }) {
  const x = (v: number) => 2 + (96 * (v - lo)) / (hi - lo);
  const pts = ORDER.map((s) => ({ s, v: trait.get(t.st[s]) }));
  const known = pts.filter((p): p is { s: StateKey; v: number } => p.v !== null).map((p) => x(p.v));
  return (
    <div className={`relative ${league ? "h-9" : "h-5"}`} aria-hidden="true">
      <span className="absolute inset-x-0 top-[9px] h-[2px] rounded-pill bg-chalk" />
      {known.length > 1 && (
        <span className="absolute top-[8px] h-1 rounded-pill bg-slate/40" style={{ left: `${Math.min(...known)}%`, width: `${Math.max(...known) - Math.min(...known)}%` }} />
      )}
      {pts.map(({ s, v }) => v !== null && (
        <span key={s} className="absolute top-[3px] h-3.5 w-3.5 -translate-x-1/2 rounded-full ring-2 ring-white" style={{ left: `${x(v)}%`, background: STATE_FILL[s] }} />
      ))}
      {league && ORDER.map((s) => (
        <span key={`l${s}`} className="absolute top-[24px] h-2 w-2 -translate-x-1/2 rounded-full border-2 bg-white" style={{ left: `${x(league[s])}%`, borderColor: STATE_FILL[s] }} />
      ))}
    </div>
  );
}

/**
 * The mean club at each scoreline, as in the zones. Not the league added up:
 * there the best clubs fill the minutes ahead, and the xGD reads +0,52
 * where a normal club has +0,14.
 */
type StateMeans = Record<StateKey, number>;
function meansOf(trait: StateTrait, clubs: { t: Totals }[]): StateMeans {
  const mean = (s: StateKey) => {
    const xs = clubs.map((c) => trait.get(c.t.st[s])).filter((v): v is number => v !== null);
    return xs.length ? sum(xs) / xs.length : 0;
  };
  return { w: mean("w"), d: mean("d"), l: mean("l") };
}

/** One trait at one scoreline: the figure, its zone, the league's. */
function StateCell({ trait, s, t, which, compare, league }: { trait: StateTrait; s: StateKey; t: Totals; which: "A" | "B"; compare: boolean; league: StateMeans | null }) {
  const m = METRIC[stateKey(s, trait)];
  const r = useReading(m, which);
  const v = m.get(t);
  const few = t.st[s].min < STATE_FLOOR_MIN;
  return (
    <div className="flex min-w-0 flex-col items-start gap-1">
      <dt className="sr-only">{compare ? `Muestra ${which}, ` : ""}{STATE_LABEL[s]}</dt>
      <dd className="flex items-center gap-1.5 text-[15px] font-medium" style={{ color: few ? "var(--color-slate)" : which === "B" ? B_COLOR : "var(--color-ink)" }}>
        <StateDot s={s} />{v === null ? "—" : fmt(trait.unit, v)}
      </dd>
      {v !== null && (
        <dd>{few ? <span className="text-[12px] text-slate">Pocos minutos</span> : <ZoneText r={r} which={which} noisy={isNoisy(m)} className="max-w-full max-sm:px-2 max-sm:whitespace-normal" />}</dd>
      )}
      {league && <dd className="text-[12px] text-slate">liga {fmt(trait.unit, Math.round(100 * league[s]) / 100 + 0)}</dd>}
    </div>
  );
}

export function StateShift({ a, b }: { a: Totals; b?: Totals | null }) {
  const { clubs } = useLab().league;
  const samples: { key: "A" | "B"; t: Totals }[] = [{ key: "A", t: a }, ...(b ? [{ key: "B" as const, t: b }] : [])];
  return (
    <div className="flex flex-col gap-3 rounded-row bg-white p-4 sm:p-5">
      {samples.map(({ key, t }) => (
        <p key={key} className="flex flex-wrap items-center gap-x-5 gap-y-1 text-[13px]">
          {b && <SampleDot which={key} />}
          {ORDER.map((s) => <StateHead key={s} s={s} t={t} />)}
        </p>
      ))}
      <ul className="flex flex-col">
        {STATE_TRAITS.map((trait) => {
          const league = meansOf(trait, clubs);
          const all = [...samples.flatMap(({ t }) => ORDER.map((s) => trait.get(t.st[s]))), ...Object.values(league)].filter((v): v is number => v !== null);
          const lo = Math.min(RANGE[trait.key][0], ...all);
          const hi = Math.max(RANGE[trait.key][1], ...all);
          return (
            <li key={trait.key} className="grid gap-x-6 gap-y-2 border-t border-chalk py-3.5 lg:grid-cols-[13rem_minmax(0,1fr)]">
              <div>
                <p className="text-[15px] font-medium text-ink">{trait.label}</p>
                <p className="text-[12px] text-slate">{trait.note}</p>
              </div>
              <div className="flex min-w-0 flex-col gap-4">
                {samples.map(({ key, t }, i) => {
                  const ref = i === samples.length - 1 ? league : null;
                  return (
                    <div key={key} className="grid items-center gap-x-8 gap-y-2 lg:grid-cols-[minmax(0,1fr)_27rem]">
                      <TraitTrack trait={trait} t={t} lo={lo} hi={hi} league={ref} />
                      <dl className="grid grid-cols-3 items-start gap-x-2">
                        {ORDER.map((s) => <StateCell key={s} trait={trait} s={s} t={t} which={key} compare={!!b} league={ref} />)}
                      </dl>
                    </div>
                  );
                })}
              </div>
            </li>
          );
        })}
      </ul>
      <p className="max-w-[110ch] text-[12px] text-slate">
        Punto lleno: el equipo{b ? " (A arriba, B debajo)" : ""}. Aro pequeño: la media de los clubes con ese mismo marcador. La etiqueta compara con los demás clubes en ese mismo marcador, y solo desde {STATE_FLOOR_MIN} minutos.
        {" "}Cuánto cambia un equipo de ganar a perder depende sobre todo del azar: apenas se repite de una mitad de la temporada a la otra.
      </p>
    </div>
  );
}

// ─── 5.8 the match, minute by minute ────────────────────────────────────────

const LAST = 90;

export function MinuteAreas({ matches, which }: { matches: LabMatch[]; which?: "A" | "B" }) {
  const { aheadAt } = useLab().league;
  const [minute, setMinute] = useState(LAST);
  const n = matches.length;
  const at = Array.from({ length: LAST + 1 }, (_, m) => {
    const c: Record<StateKey, number> = { w: 0, d: 0, l: 0 };
    for (const x of matches) c[stateAt(x, m)] += 1;
    return c;
  });
  const share = (m: number, s: StateKey) => (100 * at[m][s]) / n;
  // The plot is stretched to its box (x in minutes, y in %); the axis labels
  // are HTML around it, so they keep their size on a phone.
  const x = (m: number) => m;
  const y = (v: number) => 100 - v;
  // Bottom to top: ahead, level, behind.
  const area = (lo: (m: number) => number, hi: (m: number) => number) => {
    const ms = Array.from({ length: LAST + 1 }, (_, m) => m);
    return `M${ms.map((m) => `${x(m)},${y(hi(m))}`).join("L")}L${[...ms].reverse().map((m) => `${x(m)},${y(lo(m))}`).join("L")}Z`;
  };
  const w = (m: number) => share(m, "w");
  const wd = (m: number) => share(m, "w") + share(m, "d");
  const line = (f: (m: number) => number) => `M${aheadAt.map((_, m) => `${x(m)},${y(f(m))}`).join("L")}`;

  const clamp = (m: number) => Math.max(0, Math.min(LAST, m));
  const point = (e: PointerEvent<SVGSVGElement>) => {
    const r = e.currentTarget.getBoundingClientRect();
    setMinute(clamp(Math.round(((e.clientX - r.left) * LAST) / r.width)));
  };
  const onKey = (e: KeyboardEvent) => {
    const step: Record<string, number> = { ArrowRight: 1, ArrowUp: 1, ArrowLeft: -1, ArrowDown: -1, PageUp: 10, PageDown: -10, Home: -LAST, End: LAST };
    if (!(e.key in step)) return;
    e.preventDefault();
    setMinute((m) => clamp(m + step[e.key]));
  };
  const text = `Minuto ${minute}: ${STATES.map((s) => `${STATE_LABEL[s].toLowerCase()} ${pct(share(minute, s), 0)}`).join(", ")}`;

  return (
    <figure className="flex flex-col gap-3">
      {which && <figcaption className="flex items-center gap-2 text-[13px] text-slate"><SampleDot which={which} /> Muestra {which}</figcaption>}
      <div className="grid grid-cols-[2.5rem_minmax(0,1fr)] gap-x-2 gap-y-1.5 rounded-row bg-white p-3 text-[12px] text-slate sm:p-4">
        <div className="flex flex-col justify-between text-right leading-none" aria-hidden="true">
          {[100, 50, 0].map((v) => <span key={v}>{pct(v, 0)}</span>)}
        </div>
        <svg viewBox={`0 0 ${LAST} 100`} preserveAspectRatio="none"
          className={`block h-48 w-full cursor-crosshair touch-pan-y rounded-[4px] outline-none focus-visible:ring-2 focus-visible:ring-team focus-visible:ring-offset-2 ${which ? "" : "sm:h-72"}`}
          role="slider" tabIndex={0} aria-label={`Estado de los partidos por minuto${which ? `, muestra ${which}` : ""}`}
          aria-valuemin={0} aria-valuemax={LAST} aria-valuenow={minute} aria-valuetext={text}
          onPointerMove={point} onPointerDown={point} onKeyDown={onKey}>
          <path d={area(() => 0, w)} fill={STATE_FILL.w} fillOpacity="0.8" />
          <path d={area(w, wd)} fill={STATE_FILL.d} fillOpacity="0.55" />
          <path d={area(wd, () => 100)} fill={STATE_FILL.l} fillOpacity="0.75" />
          <g fill="none" stroke="var(--color-ink)" strokeWidth="1.5" strokeDasharray="5 4" strokeLinecap="round">
            <path d={line((m) => aheadAt[m])} vectorEffect="non-scaling-stroke" />
            <path d={line((m) => 100 - aheadAt[m])} vectorEffect="non-scaling-stroke" />
          </g>
          <line x1={45} x2={45} y1={0} y2={100} stroke="white" strokeWidth="1.5" vectorEffect="non-scaling-stroke" />
          <line x1={minute} x2={minute} y1={0} y2={100} stroke="var(--color-ink)" strokeWidth="2" vectorEffect="non-scaling-stroke" />
        </svg>
        <div className="col-start-2 flex justify-between" aria-hidden="true">
          {[0, 15, 30, 45, 60, 75, 90].map((m) => <span key={m} className="w-0 whitespace-nowrap first:text-left"><span className={m === 0 ? "" : m === LAST ? "float-right" : "inline-block -translate-x-1/2"}>{m}&apos;</span></span>)}
        </div>
      </div>
      <dl className="grid grid-cols-[auto_repeat(3,minmax(0,1fr))] items-baseline gap-x-4 text-[13px]">
        <div className="contents">
          <dt className="text-slate">Min. <span className="inline-block w-[2ch] text-right text-[18px] font-semibold text-ink">{minute}</span></dt>
          {STATES.map((s) => {
            const lg = s === "d" ? 100 - 2 * aheadAt[minute] : aheadAt[minute];
            return (
              <dd key={s} className="flex flex-wrap items-baseline gap-x-1.5">
                <StateDot s={s} />
                <span className="text-slate">{STATE_LABEL[s]}</span>
                <span className="text-[18px] font-medium text-ink">{pct(share(minute, s), 0)}</span>
                <span className="text-[12px] text-slate">liga {pct(lg, 0)}</span>
              </dd>
            );
          })}
        </div>
      </dl>
    </figure>
  );
}

// ─── 5.9 the first goal ─────────────────────────────────────────────────────

type First = "f" | "a" | "none";
const FIRST_LABEL: Record<First, string> = { f: "Marca primero", a: "Encaja primero", none: "Sin goles" };
const RESULT_LABEL: Record<StateKey, string> = { w: "Victoria", d: "Empate", l: "Derrota" };

export function FirstGoal({ matches, which }: { matches: LabMatch[]; which?: "A" | "B" }) {
  const { firstGoal } = useLab().league;
  const count: Record<First, Record<StateKey, number>> = { f: { w: 0, d: 0, l: 0 }, a: { w: 0, d: 0, l: 0 }, none: { w: 0, d: 0, l: 0 } };
  for (const m of matches) {
    const first: First = m.goals.length === 0 ? "none" : m.goals[0].f ? "f" : "a";
    count[first][m.gf > m.ga ? "w" : m.gf < m.ga ? "l" : "d"] += 1;
  }
  const n = matches.length;
  const firsts = (["f", "none", "a"] as First[]).filter((k) => sum(Object.values(count[k])) > 0);
  const results = STATES.filter((s) => firsts.some((k) => count[k][s] > 0));

  const W = 400;
  const H = 200;
  const NODE = 8;
  const GAP = 16;
  const [x0, x1] = [130, W - 92];
  const k = (H - GAP * 2) / n;
  const place = <K extends string>(keys: K[], size: (key: K) => number) => {
    let y = (H - (n * k + GAP * (keys.length - 1))) / 2;
    return new Map(keys.map((key) => {
      const h = size(key) * k;
      const at = { y, h };
      y += h + GAP;
      return [key, at] as const;
    }));
  };
  const left = place(firsts, (f) => sum(Object.values(count[f])));
  const right = place(results, (s) => sum(firsts.map((f) => count[f][s])));
  const out = new Map(firsts.map((f) => [f, left.get(f)!.y]));
  const into = new Map(results.map((s) => [s, right.get(s)!.y]));
  const ribbons: { f: First; s: StateKey; v: number; d: string }[] = [];
  for (const f of firsts) {
    for (const s of results) {
      const v = count[f][s];
      if (!v) continue;
      const h = v * k;
      const [ya, yb] = [out.get(f)!, into.get(s)!];
      out.set(f, ya + h);
      into.set(s, yb + h);
      const [a, b, m] = [x0 + NODE, x1, (x0 + NODE + x1) / 2];
      ribbons.push({ f, s, v, d: `M${a},${ya}C${m},${ya} ${m},${yb} ${b},${yb}V${yb + h}C${m},${yb + h} ${m},${ya + h} ${a},${ya + h}Z` });
    }
  }
  const total = (f: First) => sum(Object.values(count[f]));
  const ended = (s: StateKey) => sum(firsts.map((f) => count[f][s]));

  // The cursor of the phase flow (block 1.7): a ribbon, or a box with all of its ribbons.
  const [focus, setFocus] = useState<{ f?: First; s?: StateKey } | null>(null);
  const [stop, setStop] = useState(0);
  const refs = useRef<(SVGPathElement | null)[]>([]);
  const lit = (x: { f: First; s: StateKey }) => !focus || ((!focus.f || focus.f === x.f) && (!focus.s || focus.s === x.s));
  const onKey = (e: KeyboardEvent<SVGPathElement>, i: number) => {
    const to = { ArrowRight: i + 1, ArrowDown: i + 1, ArrowLeft: i - 1, ArrowUp: i - 1, Home: 0, End: ribbons.length - 1 }[e.key];
    if (e.key === "Escape") { setFocus(null); e.currentTarget.blur(); }
    if (to === undefined) return;
    e.preventDefault();
    refs.current[(to + ribbons.length) % ribbons.length]?.focus();
  };
  const games = (v: number) => `${v} ${v === 1 ? "partido" : "partidos"}`;
  const readout = (() => {
    if (!focus) return null;
    const { f, s } = focus;
    return f
      ? { title: `${FIRST_LABEL[f]}: ${games(total(f))}. De ${total(f) === 1 ? "ese" : `esos ${total(f)}`}:`, rows: results.map((x) => ({ key: x, name: RESULT_LABEL[x], v: count[f][x], on: x === s })) }
      : { title: `${RESULT_LABEL[s!]}: ${games(ended(s!))}. De ${ended(s!) === 1 ? "ese" : `esos ${ended(s!)}`}:`, rows: firsts.map((x) => ({ key: x, name: FIRST_LABEL[x], v: count[x][s!], on: false })) };
  })();
  const summary = firsts.map((f) => `${FIRST_LABEL[f]}, ${total(f)}: ${STATES.map((s) => `${RESULT_LABEL[s].toLowerCase()} ${count[f][s]}`).join(", ")}`).join(". ");
  /** The league rate of result `s` for this row; conceding first is scoring first seen from the other side. */
  const league = (f: First, s: StateKey) => firstGoal[f === "f" ? s : s === "w" ? "l" : s === "l" ? "w" : "d"];

  return (
    <figure className="flex flex-col gap-3">
      {which && <figcaption className="flex items-center gap-2 text-[13px] text-slate"><SampleDot which={which} /> Muestra {which}</figcaption>}
      <div className="rounded-row bg-white px-1.5 py-3 sm:p-4">
        <svg viewBox={`0 0 ${W} ${H}`} className="mx-auto block h-auto w-full max-w-[500px]" role="group" aria-label={`Del primer gol al resultado, en partidos. ${summary}. Recorre las conexiones con las flechas.`}
          onMouseLeave={() => { if (!refs.current.some((el) => el && el === document.activeElement)) setFocus(null); }}>
          {ribbons.map(({ f, s, v, d }, i) => (
            <path key={`${f}${s}`} ref={(el) => { refs.current[i] = el; }} d={d} fill={STATE_FILL[s]}
              fillOpacity={!focus ? 0.45 : lit({ f, s }) ? 0.75 : 0.15}
              stroke={focus?.f === f && focus.s === s ? "var(--color-ink)" : "none"} strokeWidth="1"
              role="button" tabIndex={i === stop ? 0 : -1} className="cursor-pointer outline-none"
              aria-label={`${FIRST_LABEL[f]} y acaba en ${RESULT_LABEL[s].toLowerCase()}: ${v} de ${games(total(f))}`}
              onMouseEnter={() => setFocus({ f, s })} onClick={() => setFocus({ f, s })}
              onFocus={() => { setStop(i); setFocus({ f, s }); }} onBlur={() => setFocus(null)} onKeyDown={(e) => onKey(e, i)} />
          ))}
          {firsts.map((f) => {
            const { y, h } = left.get(f)!;
            return (
              <g key={f} onMouseEnter={() => setFocus({ f })} opacity={focus?.f && focus.f !== f ? 0.55 : 1}>
                <rect x={x0} y={y} width={NODE} height={h} rx="2" fill={f === "f" ? A_COLOR : f === "a" ? "var(--color-rival)" : "var(--color-slate)"} />
                <text x={x0 - 8} y={y + h / 2 + 4} textAnchor="end" fontSize="13" fill="var(--color-ink)">{FIRST_LABEL[f]} <tspan fontWeight="600">{total(f)}</tspan></text>
              </g>
            );
          })}
          {results.map((s) => {
            const { y, h } = right.get(s)!;
            return (
              <g key={s} onMouseEnter={() => setFocus({ s })} opacity={focus?.s && focus.s !== s ? 0.55 : 1}>
                <rect x={x1} y={y} width={NODE} height={h} rx="2" fill={STATE_FILL[s]} />
                <text x={x1 + NODE + 8} y={y + h / 2 + 4} fontSize="13" fill="var(--color-ink)">{RESULT_LABEL[s]} <tspan fontWeight="600">{ended(s)}</tspan></text>
              </g>
            );
          })}
        </svg>
        <div aria-live="polite" className="mx-auto mt-2 flex min-h-[4.25rem] max-w-[500px] flex-col justify-center gap-1 rounded-row bg-panel px-4 py-2.5 text-[13px] text-slate">
          {readout ? (
            <>
              <p className="font-semibold text-ink">{readout.title}</p>
              <p className="flex flex-wrap gap-x-4 gap-y-0.5">
                {readout.rows.map((r) => <span key={r.key} className={r.on ? "font-semibold text-ink" : ""}>{r.name} {r.v}</span>)}
              </p>
            </>
          ) : <p>Pasa el cursor por una banda o una caja, tócala o usa las flechas para ver cuántos partidos son.</p>}
        </div>
      </div>
      <table className="w-full text-[13px]">
        <thead className="text-slate">
          <tr>
            <th className="pb-1 text-left font-medium">% de esos partidos</th>
            {STATES.map((s) => <th key={s} className="pb-1 text-right font-medium">{RESULT_LABEL[s]}</th>)}
          </tr>
        </thead>
        <tbody>
          {(["f", "a"] as First[]).map((f) => (
            <tr key={f} className="border-t border-chalk">
              <th className="py-1.5 text-left font-medium text-ink">{FIRST_LABEL[f]}</th>
              {STATES.map((s) => (
                <td key={s} className="py-1.5 text-right whitespace-nowrap">
                  <span className="font-medium text-ink">{total(f) ? pct((100 * count[f][s]) / total(f), 0) : "—"}</span>
                  <span className="block text-[12px] text-slate sm:ml-1.5 sm:inline">liga {pct(league(f, s), 0)}</span>
                </td>
              ))}
            </tr>
          ))}
        </tbody>
      </table>
    </figure>
  );
}

// ─── 5.10 how the shots come, by scoreline ──────────────────────────────────

export function ShotsByState({ a, b }: { a: Totals; b?: Totals | null }) {
  const league = useLab().league.all;
  const samples = [{ key: "A" as const, t: a, color: A_COLOR }, ...(b ? [{ key: "B" as const, t: b, color: B_COLOR }] : [])];
  const share = (t: Totals, s: StateKey, i: number) => {
    const all = sum(t.st[s].playShots);
    return t.st[s].min >= STATE_HIDE_MIN && all > 0 ? (100 * t.st[s].playShots[i]) / all : null;
  };
  const max = Math.max(...PLAY_TYPES.flatMap((_, i) => STATES.flatMap((s) => [share(league, s, i) ?? 0, ...samples.map(({ t }) => share(t, s, i) ?? 0)])));
  const w = (v: number) => `${(100 * v) / max}%`;
  const heading = (s: StateKey) => (
    <span className="block font-normal">
      {samples.map(({ key, t }) => (
        <span key={key} className="flex items-center gap-1.5">
          {b && <SampleDot which={key} />}
          <StateDot s={s} />
          <span className="font-semibold text-ink">{STATE_LABEL[s]}</span>
          <span className="text-slate">{dec(sum(t.st[s].playShots), 0)} tiros</span>
        </span>
      ))}
    </span>
  );
  return (
    <div className="rounded-row bg-white p-4 sm:p-5">
      <div className="mb-3 flex flex-wrap gap-x-5 gap-y-1 text-[13px] md:hidden">{ORDER.map((s) => <Fragment key={s}>{heading(s)}</Fragment>)}</div>
      <StatTable label="Porcentaje de los tiros de cada marcador, por tipo de jugada" first="% de los tiros de cada marcador"
        grid="md:grid-cols-[11.5rem_repeat(3,minmax(0,1fr))]"
        columns={ORDER.map((s) => ({ key: s, label: heading(s), short: STATE_LABEL[s] }))}
        rows={PLAY_TYPES.map((p, i) => ({
          key: p, name: sequenceKind(p),
          lines: [{ key: "all", cells: ORDER.map((s) => {
            const lg = share(league, s, i) ?? 0;
            return (
              <span key={s} className="grid items-center gap-x-2 md:grid-cols-[minmax(0,1fr)_2.75rem]">
                <span className="relative flex flex-col gap-[3px] py-[3px]" aria-hidden="true">
                  {samples.map(({ key, t, color }) => (
                    <span key={key} className={`block rounded-pill ${b ? "h-1.5" : "h-2.5"}`} style={{ width: w(share(t, s, i) ?? 0), background: color }} />
                  ))}
                  <span className="absolute inset-y-0 w-[2px] bg-ink" style={{ left: w(lg) }} />
                </span>
                <span className="flex gap-1.5 text-[12px] leading-tight whitespace-nowrap md:flex-col md:text-[13px] md:gap-0 md:text-right">
                  {samples.map(({ key, t, color }) => {
                    const v = share(t, s, i);
                    return <span key={key} style={{ color: b ? color : "var(--color-ink)" }}>{b && <span className="sr-only">Muestra {key} </span>}{v === null ? "—" : pct(v, 0)}</span>;
                  })}
                  <span className="sr-only">, liga {pct(lg, 0)}</span>
                </span>
              </span>
            );
          }) }],
        }))} />
      <p className="mt-3 text-[12px] text-slate">Raya negra: La Liga con ese mismo marcador.</p>
    </div>
  );
}

// ─── 5.11 defending, by scoreline ───────────────────────────────────────────

/** Zones 1-3 of the 30 (first strip, central channels) are exactly the own penalty area. */
const ownBox = (z: number[]) => sum(z.slice(1, 4));
/** Strips 5 and 6: from x = 70 m. */
const high = (z: number[]) => sum(z.slice(20));

const DEFENCE_ROWS: { label: string; get: (s: StateTotals) => number | null }[] = [
  { label: "Acciones defensivas en su área", get: (s) => per90(ownBox(s.zDef), s) },
  { label: "Despejes", get: (s) => per90(s.clearances, s) },
  { label: "Acciones defensivas, todas", get: (s) => per90(sum(s.zDef), s) },
  { label: "Recuperaciones (con intercepciones y entradas ganadas)", get: (s) => per90(sum(s.zRecov), s) },
  { label: "Recuperaciones en el último tercio", get: (s) => per90(high(s.zRecov), s) },
];

type DefView = "def" | "recov";
const DEF_VIEW: Record<DefView, { label: string; noun: string; zones: (s: StateTotals) => number[] }> = {
  def: { label: "Acciones defensivas", noun: "de sus acciones defensivas", zones: (s) => s.zDef },
  recov: { label: "Recuperaciones", noun: "de sus recuperaciones", zones: (s) => s.zRecov },
};

export function DefenceByState({ a, b }: { a: Totals; b?: Totals | null }) {
  const league = useLab().league.all;
  const [view, setView] = useState<DefView>("def");
  const v = DEF_VIEW[view];
  const samples = [{ key: "A" as const, t: a, color: A_COLOR }, ...(b ? [{ key: "B" as const, t: b, color: B_COLOR }] : [])];
  const shares = (t: Totals, s: StateKey) => {
    const z = v.zones(t.st[s]);
    const all = sum(z);
    return t.st[s].min >= STATE_HIDE_MIN && all > 0 ? z.map((x) => (100 * x) / all) : null;
  };
  // One scale for every pitch shown, so a darker zone always means a bigger share.
  const max = Math.max(...samples.flatMap(({ t }) => ORDER.flatMap((s) => shares(t, s) ?? [0])));
  const box = projectRect("horizontal", 0, 13.84, 16.5, 54.16);
  return (
    <div className="flex flex-col gap-5">
      <div role="group" aria-label="Qué mostrar en los campos" className="flex gap-1 self-start rounded-pill bg-panel-deep p-1">
        {(Object.keys(DEF_VIEW) as DefView[]).map((key) => (
          <button key={key} type="button" aria-pressed={view === key} onClick={() => setView(key)}
            className={`rounded-pill px-3 py-1 text-[13px] font-semibold ${view === key ? "bg-team text-white" : "text-team hover:bg-chalk"}`}>
            {DEF_VIEW[key].label}
          </button>
        ))}
      </div>
      {samples.map(({ key, t, color }) => (
        <div key={key} className="flex flex-col gap-2">
          {b && <p className="flex items-center gap-2 text-[13px] text-slate"><SampleDot which={key} /> Muestra {key}</p>}
          <div className="grid gap-5 md:grid-cols-3">
            {ORDER.map((s) => {
              const z = shares(t, s);
              const inBox = z ? ownBox(z) : null;
              return (
                <figure key={s} className="flex flex-col gap-1.5">
                  <figcaption className="text-[13px]"><StateHead s={s} t={t} /></figcaption>
                  <Pitch title={`${v.label}, ${STATE_LABEL[s].toLowerCase()}${b ? `, muestra ${key}` : ""}: ${inBox === null ? "sin minutos suficientes" : `${pct(inBox, 0)} en su propia área`}`}
                    lineColor="var(--color-ink)" lineOpacity={0.35} cased
                    underlay={z && (
                      <g fill={color}>
                        {ZONE_IDS.map((id, i) => {
                          const r = zoneRect("horizontal", id);
                          return <rect key={id} x={r.x} y={r.y} width={r.width} height={r.height} fillOpacity={heatOpacity(z[i], max)} />;
                        })}
                      </g>
                    )}>
                    {z && <rect x={box.x} y={box.y} width={box.width} height={box.height} fill="none" stroke="var(--color-ink)" strokeWidth="0.9" strokeLinejoin="round" />}
                  </Pitch>
                  <p className="text-[13px] text-slate">
                    {inBox === null ? "Menos de 30 minutos: no se dibuja." : <><span className="text-[18px] font-medium text-ink">{pct(inBox, 0)}</span> {v.noun}, en su área</>}
                  </p>
                </figure>
              );
            })}
          </div>
        </div>
      ))}
      <p className="text-[12px] text-slate">Color: % de esas acciones en cada zona, con la misma escala en todos los campos. Recuadro: su propia área. Ataca hacia la derecha; la banda derecha queda abajo.</p>
      <div className="rounded-row bg-white p-4 sm:p-5">
        <StatTable label="Acciones defensivas según el marcador" first="Acción" align="right"
          grid="md:grid-cols-[minmax(0,1.3fr)_repeat(3,minmax(0,1fr))]"
          columns={ORDER.map((s) => ({ key: s, label: <span className="inline-flex items-center gap-1.5"><StateDot s={s} />{STATE_LABEL[s]}</span>, short: STATE_LABEL[s] }))}
          rows={DEFENCE_ROWS.map((r) => ({
            key: r.label, name: r.label,
            lines: [{ key: "all", cells: ORDER.map((s) => (
              <span key={s} className="flex flex-wrap items-baseline gap-x-2 md:justify-end">
                {samples.map(({ key, t, color }) => {
                  const x = r.get(t.st[s]);
                  return <span key={key} className="font-medium" style={{ color: b ? color : t.st[s].min < STATE_FLOOR_MIN ? "var(--color-slate)" : "var(--color-ink)" }}>{b && <span className="sr-only">Muestra {key} </span>}{x === null ? "—" : dec(x, 1)}</span>;
                })}
                <span className="text-[12px] text-slate">liga {dec(r.get(league.st[s]) ?? 0, 1)}</span>
              </span>
            )) }],
          }))} />
      </div>
    </div>
  );
}
