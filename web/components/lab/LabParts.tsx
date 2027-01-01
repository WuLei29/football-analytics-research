"use client";

/**
 * LabParts — the drawing primitives of the laboratory (md/DATA_LAB.md).
 *
 * Renders: block panels, metric names with their definition on hover or
 * focus, figure cards, zone / dumbbell rows (labels and bars from Zones.tsx),
 * stacked bars, the lane pitch (one third, its five lanes, a bar per lane),
 * the 30-zone heat pitch (single, pair, difference), scatters (club crests
 * in the team analysis, A/B dots in a comparison), the season path, the
 * phase Sankey and the phase grid (fases del juego), the defensive-line
 * pitch, the table of tipos de jugada,
 * histograms, match state strips and 15-minute bands (the corner blocks moved to
 * SetPieces.tsx, 16 Dec 2026).
 * Props: each takes the sample sums already formed (`Totals`) or plain
 *        numbers; the mode (league or comparison) comes from `LabContext`.
 * Data:  `lib/lab/data.ts` (teams/{team}/lab.json) through `lib/lab/metrics.ts`.
 *
 * Deviations, deliberate for a layout demo: copy is in `lib/lab/metrics.ts`
 * and inline here rather than `lib/labels.ts`; the charts are static images
 * (no roving tab stop or readout yet) — the interaction model of MatchMap is
 * added when a block is built for real. Sample B is drawn in mauve
 * (`sample-b`, DATA_LAB Q8 revised 22 Dec 2026): not rival, because B is
 * often the same club, and not slate, which reads as disabled.
 *
 * Review of 13 Nov 2026 (the author): definitions open on hover and on
 * keyboard focus, not on click; shares of the pitch (thirds, lanes) are drawn
 * on a pitch instead of as plain bars; the season path is cumulative points
 * against xP and the league's pace, and in a comparison the two samples'
 * running averages on one axis. SVG text is used for the data labels on the
 * small pitches (as the zone numbers already were): the pitch is the axis.
 */

import { createContext, Fragment, useContext, useEffect, useRef, useState, type KeyboardEvent, type ReactNode } from "react";

import { dec, pct, signed } from "@/lib/format";
import { sequenceKind } from "@/lib/labels";
import { CLUB, flowNodes, PHASE_GRID, PLAY_TYPES, seasonLabel, type Lab, type LabMatch, type League, type PhaseFlow, type PlayType, type Totals } from "@/lib/lab/data";
import { fmt, fmtDelta } from "@/lib/lab/units";
import { gapSize, isNoisy, METRIC, noisyReason, OPEN_TYPES, readMetric, spread, type LabMetric } from "@/lib/lab/metrics";
import type { Reference } from "@/lib/lab/reference";
import type { Reading } from "@/lib/lab/zones";
import { heatOpacity } from "@/lib/viz/scale";
import { project, projectRect, zoneRect, ZONE_IDS, ZONE_Y_BOUNDARIES } from "@/lib/viz/pitch";
import { DefinedTerm } from "@/components/viz/DefinedTerm";
import { Pitch } from "@/components/viz/Pitch";
import { PlayTypeIcon } from "./PlayTypeIcon";

import { ZoneBar } from "@/components/viz/ZoneMarks";

import { ClubStrip, DetailContext, DetailNote, ZoneMeter, ZoneText } from "./Zones";

// ─── context ────────────────────────────────────────────────────────────────

export interface LabCtx {
  compare: boolean;
  /** The clubs of the seasons in play, whole seasons: every mean, range and mark drawn on a chart. */
  league: League;
  /** The clubs each sample is compared with: every zone. */
  refA: Reference;
  refB: Reference | null;
  A: Totals;
  B: Totals | null;
  /** Below the sample floor: no verdict colour, a note instead. */
  smallA: boolean;
  smallB: boolean;
}

export const LabContext = createContext<LabCtx | null>(null);

export function useLab(): LabCtx {
  const c = useContext(LabContext);
  if (!c) throw new Error("LabParts used outside LabContext");
  return c;
}

export const A_COLOR = "var(--color-team)";
export const B_COLOR = "var(--color-sample-b)";

// ─── formatting and verdicts ────────────────────────────────────────────────

export { fmt };

/** Colour of a difference A − B: good / bad by the metric's direction. */
function deltaColor(m: LabMetric, d: number): string {
  if (m.better === null || isNoisy(m) || Math.abs(d) < 1e-9) return "var(--color-slate)";
  const better = m.better === "up" ? d > 0 : d < 0;
  return better ? "var(--color-good)" : "var(--color-bad)";
}

/** A sample's figure against its clubs; null under the sample floor or while they load. */
export function useReading(m: LabMetric, which: "A" | "B" = "A"): Reading | null {
  const { A, B, refA, refB, smallA, smallB } = useLab();
  const [t, ref, small] = which === "A" ? [A, refA, smallA] : [B, refB, smallB];
  return !t || !ref || small ? null : readMetric(m, t, ref.clubs);
}

// ─── block shell ────────────────────────────────────────────────────────────

/**
 * A titled panel. `detail` adds "Ver detalle", which turns the bars inside
 * (`ZoneMeter`) into the league's clubs, one dot each. `id` is the block's
 * number in DATA_LAB: the anchor of the section, never printed.
 */
export function Block({ id, title, dek, children, className = "", spot = false, detail = false }: { id: string; title: string; dek?: string; children: ReactNode; className?: string; spot?: boolean; detail?: boolean }) {
  const [wanted, setOpen] = useState(false);
  // Under the sample floor nothing is compared: there is no detail to open.
  const { compare, smallA, smallB } = useLab();
  const offered = detail && !(smallA && (!compare || smallB));
  const open = offered && wanted;
  return (
    <section className={`${spot ? "bg-spot" : "bg-panel"} min-w-0 scroll-mt-[190px] rounded-panel p-5 outline-none sm:p-7 ${className}`} id={`bloque-${id}`} tabIndex={-1} aria-labelledby={`blk-${id}`}>
      <header className="mb-4 flex flex-col gap-1">
        <div className="flex items-start justify-between gap-4">
          <div className="flex min-w-0 flex-wrap items-baseline gap-x-3 gap-y-1">
            <h3 id={`blk-${id}`} className="text-[18px] font-semibold text-ink">{title}</h3>
          </div>
          {offered && (
            <button type="button" aria-expanded={open} aria-label={`${open ? "Ocultar" : "Ver"} detalle: ${title}`} onClick={() => setOpen(!open)}
              className={`-mt-1 shrink-0 rounded-pill px-3.5 py-2 text-[13px] leading-none font-semibold whitespace-nowrap text-team ${spot ? "bg-white hover:bg-spot-deep" : "bg-panel-deep hover:bg-chalk"}`}>
              {open ? "Ocultar detalle" : "Ver detalle"}
            </button>
          )}
        </div>
        {dek && <p className={`text-[14px] ${spot ? "text-spot-text" : "text-slate"}`}>{dek}</p>}
      </header>
      {open && <DetailNote />}
      <DetailContext.Provider value={open}>{children}</DetailContext.Provider>
    </section>
  );
}

/** The metric's name; its definition opens on hover, tap or focus. */
export function MetricName({ m, className = "" }: { m: LabMetric; className?: string }) {
  return (
    <DefinedTerm label={m.label} className={className}>
      <span>{m.def}</span>
      {isNoisy(m) ? <span className="text-[12px] font-medium text-ink">Muy variable: {noisyReason(m)}</span>
        : m.better !== "up" && <span className="text-[12px] font-medium text-ink">{m.better === null ? "Rasgo de estilo: ni mejor ni peor, la barra solo dice si es más o menos que la media." : "Menos es mejor."}</span>}
    </DefinedTerm>
  );
}

/** One of a few views of the same chart. */
export function Pills<T extends string>({ label, value, options, onChange }: {
  label: string; value: T; options: readonly (readonly [T, string])[]; onChange: (v: T) => void;
}) {
  return (
    <div role="group" aria-label={label} className="flex flex-wrap gap-1 self-start rounded-pill bg-panel-deep p-1">
      {options.map(([k, text]) => (
        <button key={k} type="button" aria-pressed={value === k} onClick={() => onChange(k)}
          className={`rounded-pill px-3 py-1 text-[13px] font-semibold ${value === k ? "bg-team text-white" : "text-team hover:bg-chalk"}`}>
          {text}
        </button>
      ))}
    </div>
  );
}

// ─── figure cards ───────────────────────────────────────────────────────────

/** "pequeña" / "grande" beside a difference, against what separates two clubs (`gapSize`). */
function GapWord({ size }: { size: ReturnType<typeof gapSize> }) {
  return size && <span className="ml-1.5 text-[12px] font-normal text-slate">{size === "small" ? "pequeña" : "grande"}</span>;
}

export function Figures({ keys }: { keys: string[] }) {
  return (
    <div className={`grid grid-cols-2 gap-3 md:grid-cols-3 ${keys.length === 6 ? "" : "xl:grid-cols-5"}`}>
      {keys.map((k) => <FigureCard key={k} m={METRIC[k]} />)}
    </div>
  );
}

function FigureCard({ m }: { m: LabMetric }) {
  const { compare, A, B, league } = useLab();
  const readings = { A: useReading(m, "A"), B: useReading(m, "B") };
  const detail = useContext(DetailContext);
  const a = m.get(A);
  const b = B ? m.get(B) : null;
  const tally = compare ? null : m.tally?.(A);
  const size = a === null || b === null ? null : gapSize(m, a - b, league);
  const format = (v: number) => fmt(m.unit, v);
  return (
    <div className="flex min-w-0 flex-col items-start gap-2 rounded-panel bg-white p-4 shadow-[var(--shadow-raised)]">
      {!compare && <ZoneText r={readings.A} noisy={isNoisy(m)} />}
      <MetricName m={m} className="text-[14px] font-medium text-ink" />
      {!compare ? (
        <>
          <span className="text-[30px] leading-none font-light text-ink">{tally?.value ?? fmt(m.unit, a)}</span>
          {tally && <span className="text-[13px] text-slate">{tally.note}</span>}
          <span className="mt-auto w-full pt-2"><ZoneMeter r={readings.A} format={format} /></span>
        </>
      ) : (
        <div className="flex w-full flex-col gap-1.5">
          {([["A", a, "text-[26px]", A_COLOR, A], ["B", b, "text-[20px]", "var(--color-slate)", B]] as const).map(([which, v, text, color, t]) => (
            <span key={which} className="flex flex-col gap-1">
              <span className="flex flex-wrap items-center gap-x-2 gap-y-1">
                <SampleDot which={which} />
                <span className={`${text} leading-none font-light`} style={{ color }}>{fmt(m.unit, v)}</span>
                <ZoneText r={readings[which]} which={which} noisy={isNoisy(m)} />
                {t && m.tally && <span className="text-[13px] text-slate">{m.tally(t)?.short}</span>}
              </span>
              {detail && <ClubStrip r={readings[which]} format={format} which={which} />}
            </span>
          ))}
          {a !== null && b !== null && (
            <span className="text-[14px] font-semibold" style={{ color: size === "small" ? "var(--color-slate)" : deltaColor(m, a - b) }}>
              {fmtDelta(m.unit, a - b)}<GapWord size={size} />
            </span>
          )}
        </div>
      )}
    </div>
  );
}

export function SampleDot({ which }: { which: "A" | "B" }) {
  return (
    <span
      className="inline-flex h-5 w-5 shrink-0 items-center justify-center rounded-full text-[11px] font-bold text-white"
      style={{ background: which === "A" ? A_COLOR : B_COLOR }}
      aria-label={`Muestra ${which}`}
    >
      {which}
    </span>
  );
}

// ─── rows: zone (team analysis) or dumbbell (comparison) ───────────────────

/** `legend`: how to read the dumbbells, in a comparison. */
export function Rows({ keys, columns = 1, legend = false }: { keys: string[]; columns?: 1 | 2 | 3; legend?: boolean }) {
  const { compare } = useLab();
  return (
    <>
      <dl className={`grid gap-x-8 gap-y-4 ${columns === 2 ? "md:grid-cols-2" : columns === 3 ? "md:grid-cols-3" : ""}`}>
        {keys.map((k) => (compare ? <DumbbellRow key={k} m={METRIC[k]} /> : <ZoneRow key={k} m={METRIC[k]} />))}
      </dl>
      {legend && compare && <CompareKey />}
    </>
  );
}

function CompareKey() {
  return (
    <p className="mt-5 border-t border-chalk pt-3 text-[12px] text-slate">
      La barra es el rango de los clubes en toda la temporada, y la raya, su media. La diferencia va en verde si A mejora, en rojo si empeora y en gris si es pequeña, un rasgo de estilo o una métrica muy variable; «pequeña» y «grande» la miden contra lo que separa a dos clubes de La Liga.
    </p>
  );
}

function ZoneRow({ m }: { m: LabMetric }) {
  const { A } = useLab();
  const r = useReading(m);
  return (
    <div>
      <div className="flex items-baseline justify-between gap-3 text-[14px]">
        <dt className="flex flex-wrap items-baseline gap-x-2.5 gap-y-1 text-slate"><MetricName m={m} /><ZoneText r={r} noisy={isNoisy(m)} /></dt>
        <dd className="shrink-0 font-medium text-ink">{fmt(m.unit, m.get(A))}</dd>
      </div>
      <dd className="mt-2"><ZoneMeter r={r} format={(v) => fmt(m.unit, v)} /></dd>
    </div>
  );
}

/** A and B as two dots on the league's range (mean ± 2.5 sd), mean ticked. */
function DumbbellRow({ m }: { m: LabMetric }) {
  const { A, B, league } = useLab();
  const a = m.get(A);
  const b = B ? m.get(B) : null;
  const readings = { A: useReading(m, "A"), B: useReading(m, "B") };
  const detail = useContext(DetailContext);
  const { mean, sd } = spread(m, league);
  const size = a === null || b === null ? null : gapSize(m, a - b, league);
  const lo = mean - 2.5 * sd;
  const hi = mean + 2.5 * sd;
  const xs = (v: number) => 4 + (92 * (Math.min(hi, Math.max(lo, v)) - lo)) / (hi - lo || 1);
  return (
    <div>
      <div className="flex flex-wrap items-baseline justify-between gap-x-3 text-[14px]">
        <dt className="text-slate"><MetricName m={m} /></dt>
        <dd className="flex flex-wrap items-baseline gap-x-2">
          <span className="font-medium" style={{ color: A_COLOR }}>{fmt(m.unit, a)}</span>
          <span style={{ color: B_COLOR }}>{fmt(m.unit, b)}</span>
          {a !== null && b !== null && (
            <span className="text-[13px] font-semibold" style={{ color: size === "small" ? "var(--color-slate)" : deltaColor(m, a - b) }}>
              {fmtDelta(m.unit, a - b)}<GapWord size={size} />
            </span>
          )}
        </dd>
      </div>
      <svg viewBox="0 0 100 10" preserveAspectRatio="none" className="mt-1.5 h-2.5 w-full" aria-hidden="true">
        <line x1="4" y1="5" x2="96" y2="5" stroke="var(--color-chalk)" strokeWidth="6" strokeLinecap="round" vectorEffect="non-scaling-stroke" />
        <line x1={xs(mean)} y1="1" x2={xs(mean)} y2="9" stroke="var(--color-slate)" strokeWidth="1" vectorEffect="non-scaling-stroke" />
        {a !== null && b !== null && (
          <line x1={xs(a)} y1="5" x2={xs(b)} y2="5" stroke="var(--color-slate)" strokeOpacity="0.5" strokeWidth="2" vectorEffect="non-scaling-stroke" />
        )}
        {/* Zero-length round-capped strokes: dots that stay round when the row stretches. */}
        {b !== null && <line x1={xs(b)} y1="5" x2={xs(b)} y2="5" stroke={B_COLOR} strokeWidth="10" strokeLinecap="round" vectorEffect="non-scaling-stroke" />}
        {a !== null && <line x1={xs(a)} y1="5" x2={xs(a)} y2="5" stroke={A_COLOR} strokeWidth="10" strokeLinecap="round" vectorEffect="non-scaling-stroke" />}
      </svg>
      <dd className={`mt-1.5 flex gap-x-5 gap-y-1.5 ${detail ? "flex-col" : "flex-wrap"}`}>
        {isNoisy(m) && !detail ? <ZoneText r={null} noisy /> : (["A", "B"] as const).map((which) => (
          <span key={which} className="flex flex-col gap-1 text-[13px]">
            <span className="flex items-baseline gap-1.5">
              <span className="font-semibold" style={{ color: which === "A" ? A_COLOR : B_COLOR }}>{which}</span>
              <ZoneText r={readings[which]} which={which} noisy={isNoisy(m)} />
            </span>
            {detail && <ClubStrip r={readings[which]} format={(v) => fmt(m.unit, v)} which={which} />}
          </span>
        ))}
      </dd>
    </div>
  );
}

// ─── composition ────────────────────────────────────────────────────────────

const TONES = [1, 0.66, 0.42, 0.24, 0.12];
/**
 * The k-th tone of a colour, MIXED with white rather than faded with CSS
 * opacity: opacity also faded the label inside the segment (review of 16 Nov
 * 2026: the third segment's "10 %" was unreadable).
 */
const tone = (color: string, k: number) => `color-mix(in srgb, ${color} ${Math.round(100 * (TONES[k] ?? 0.1))}%, white)`;
const toneInk = (k: number) => (k < 2 ? "#fff" : "var(--color-ink)");

type Part = { label: string; value: number };
const widths = (parts: Part[]) => {
  const total = parts.reduce((s, p) => s + p.value, 0) || 1;
  return parts.map((p) => (100 * p.value) / total);
};

function Bar({ parts, color }: { parts: Part[]; color: string }) {
  const w = widths(parts);
  return (
    <div className="flex h-7 w-full overflow-hidden rounded-pill bg-white">
      {parts.map((p, i) => (
        <div key={p.label} className="flex h-full items-center justify-center text-[12px] font-semibold"
          style={{ width: `${w[i]}%`, background: tone(color, i), color: toneInk(i) }} title={`${p.label}: ${pct(w[i], 1)}`}>
          {w[i] >= 9 ? pct(w[i], 0) : ""}
        </div>
      ))}
    </div>
  );
}

/**
 * The share bar's twin: the same segments, each filled from its left edge to
 * its own rate (accuracy, % ending in a shot) over a pale track, the rate
 * written under it. Read: "53 % of the passes are short, and 91 % of those
 * arrive".
 */
function RateBar({ parts, rates, color, label }: { parts: Part[]; rates: (number | null)[]; color: string; label: string }) {
  const w = widths(parts);
  return (
    <div className="flex min-w-0 flex-1 flex-col gap-1">
      <div className="flex h-3 w-full gap-[2px]">
        {parts.map((p, i) => (
          <div key={p.label} className="h-full overflow-hidden rounded-[3px]" style={{ width: `${w[i]}%`, background: "var(--color-chalk)" }}
            title={`${p.label}: ${rates[i] === null ? "—" : pct(rates[i]!, 1)} ${label}`}>
            <div className="h-full" style={{ width: `${rates[i] ?? 0}%`, background: tone(color, Math.min(i, 2)) }} />
          </div>
        ))}
      </div>
      <div className="flex w-full gap-[2px] text-[12px] leading-none">
        {parts.map((p, i) => (
          <span key={p.label} className="truncate font-semibold text-ink" style={{ width: `${w[i]}%` }}>
            {w[i] >= 7 && rates[i] !== null ? pct(rates[i]!, 0) : ""}
          </span>
        ))}
      </div>
    </div>
  );
}

/** Comparison twin of `RateBar`: per category, A's rate and B's on one 0–100 scale. */
function RateCompare({ parts, a, b, label, better = "up" }: { parts: Part[]; a: (number | null)[]; b: (number | null)[]; label: string; better?: "up" | "down" }) {
  return (
    <div className="flex flex-col gap-1.5">
      <span className="text-[12px] font-medium text-slate">{label}, en cada tipo</span>
      {parts.map((p, i) => {
        const d = a[i] === null || b[i] === null ? null : a[i]! - b[i]!;
        const good = d === null || Math.abs(d) < 0.5 ? null : better === "up" ? d > 0 : d < 0;
        return (
          <div key={p.label} className="grid grid-cols-[minmax(0,7.5rem)_1fr_3.5rem] items-center gap-3 text-[12px]">
            <span className="truncate text-ink">{p.label}</span>
            <span className="flex flex-col gap-[3px]">
              {([["A", a[i], A_COLOR], ["B", b[i], B_COLOR]] as const).map(([k, v, c]) => (
                <span key={k} className="flex items-center gap-2">
                  <span className="h-1.5 flex-1 overflow-hidden rounded-pill bg-white">
                    <span className="block h-full rounded-pill" style={{ width: `${v ?? 0}%`, background: c }} />
                  </span>
                  <span className="w-[4ch] text-right font-semibold" style={{ color: c }}>{v === null ? "—" : pct(v, 0)}</span>
                </span>
              ))}
            </span>
            <span className="text-right font-semibold" style={{ color: good === null ? "var(--color-slate)" : good ? "var(--color-good)" : "var(--color-bad)" }}>
              {d === null ? "—" : signed(d, 1)}
            </span>
          </div>
        );
      })}
    </div>
  );
}

/**
 * One horizontal stacked bar per sample, with its key. With `rates`, each
 * sample's share bar gets its `RateBar` twin underneath (team analysis), or
 * the rates are set side by side per category (comparison).
 */
export function Stacked({ title, partsA, partsB, ratesA, ratesB, rateLabel = "", rateBetter = "up" }: {
  title: string;
  partsA: Part[];
  partsB?: Part[];
  /** Per part, a rate in % (accuracy, % ending in a shot); null = no attempts. */
  ratesA?: (number | null)[];
  ratesB?: (number | null)[];
  rateLabel?: string;
  rateBetter?: "up" | "down";
}) {
  const tag = (s: string) => <span className="w-14 shrink-0 text-[12px] font-medium text-slate">{s}</span>;
  const single = !partsB;
  return (
    <figure className="flex flex-col gap-2">
      <figcaption className="text-[14px] font-medium text-ink">{title}</figcaption>
      {single && ratesA ? (
        <>
          <div className="flex items-center gap-2">{tag("Reparto")}<Bar parts={partsA} color={A_COLOR} /></div>
          <div className="flex items-start gap-2">{tag(rateLabel)}<RateBar parts={partsA} rates={ratesA} color={A_COLOR} label={rateLabel.toLowerCase()} /></div>
        </>
      ) : (
        <>
          <div className="flex items-center gap-2">{!single && <SampleDot which="A" />}<Bar parts={partsA} color={A_COLOR} /></div>
          {partsB && <div className="flex items-center gap-2"><SampleDot which="B" /><Bar parts={partsB} color={B_COLOR} /></div>}
        </>
      )}
      <ul className="flex flex-wrap gap-x-4 gap-y-1 text-[13px] text-slate">
        {partsA.map((p, i) => (
          <li key={p.label} className="flex items-center gap-1.5">
            <span className="inline-block h-2.5 w-2.5 rounded-full" style={{ background: tone(A_COLOR, i) }} />
            {p.label}
          </li>
        ))}
      </ul>
      {!single && ratesA && ratesB && <RateCompare parts={partsA} a={ratesA} b={ratesB} label={rateLabel} better={rateBetter} />}
    </figure>
  );
}

/** Lane names as they read across a vertical pitch, left to right. */
const LANES_LEFT_TO_RIGHT = [4, 3, 2, 1, 0];
const LANE_SHORT = ["Banda der.", "Int. der.", "Centro", "Int. izq.", "Banda izq."];

/**
 * One stretch of a vertical pitch (attack up, right flank on the right), its
 * five lanes marked, and a bar per lane standing on the line being crossed:
 * the share of the crossings that went through it. The line itself is not
 * drawn (review of 16 Nov 2026: the bars float, the pitch markings say where
 * they stand). `inner` (block 1.9) turns each bar into share + outcome: the bar is
 * drawn pale and its part from the line up to `inner`% of its height in the
 * full colour (the crossings that ended in a shot), the rate written under
 * the line (review of 16 Nov 2026: it replaced a cramped text note).
 */
export function LanePitch({ title, line, from, to, a, b, inner, innerLabel = "", className = "max-w-[380px]" }: {
  title: string;
  /** The line crossed, metres from the own goal (35 or 70). */
  line: number;
  /** The stretch shown, metres from the own goal. */
  from: number;
  to: number;
  a: number[];
  b?: number[];
  /** Team analysis only: per lane, % of the crossings that ended in a shot (a comparison draws them on a second pitch). */
  inner?: number[];
  /** Key line for the inner fill. */
  innerLabel?: string;
  className?: string;
}) {
  const max = Math.max(...a, ...(b ?? []), 1e-9);
  // Labels stack above the taller bar of the lane: A, then B.
  const labelLines = 1 + (b ? 1 : 0);
  // Review of 22 Dec 2026: two smaller lines in a comparison, inside the narrow lanes.
  const size = b ? 2.6 : 3.6;
  const step = b ? 3.2 : 4.4;
  // Review of 16 Nov 2026 (2nd): short, slim bars, so the pitch reads first.
  const room = Math.min(9, to - line - 2 - step * labelLines);
  const vb = `-2.5 ${105 - to - 2.5} 73 ${to - from + 3.5}`;
  const ys = ZONE_Y_BOUNDARIES;
  const halo = { stroke: "var(--viz-ground, #fff)", strokeWidth: 0.9, paintOrder: "stroke" as const };
  const lanes = a.map((va, i) => {
    const vb_ = b?.[i];
    const mid = (ys[i] + ys[i + 1]) / 2;
    const half = (b ? 2.8 : 1.8);
    const [lo, hi] = [mid - half, mid + half];
    const len = (v: number) => Math.max(0.6, (room * v) / max);
    const rect = (v: number, y0: number, y1: number, color: string, rate?: number) => {
      const r = projectRect("vertical", line, y0, line + len(v), y1);
      if (rate === undefined) return <rect x={r.x} y={r.y} width={r.width} height={r.height} rx="0.6" fill={color} />;
      const s = projectRect("vertical", line, y0, line + (len(v) * rate) / 100, y1);
      return (
        <g>
          <rect x={r.x} y={r.y} width={r.width} height={r.height} rx="0.6" fill={`color-mix(in srgb, ${color} 30%, white)`} />
          <rect x={s.x} y={s.y} width={s.width} height={s.height} rx="0.6" fill={color} />
        </g>
      );
    };
    const top = line + Math.max(len(va), vb_ === undefined ? 0 : len(vb_)) + 1.6;
    const at = (k: number) => project("vertical", top + step * k, mid);
    const lines: ReactNode[] = [
      <text key="a" x={at(0).x} y={at(0).y} textAnchor="middle" fontSize={size} fontWeight="600" fill={A_COLOR} {...halo}>{b ? `A ${pct(va, 0)}` : pct(va, 0)}</text>,
    ];
    if (vb_ !== undefined) lines.push(<text key="b" x={at(1).x} y={at(1).y} textAnchor="middle" fontSize={size} fontWeight="600" fill={B_COLOR} {...halo}>{`B ${pct(vb_, 0)}`}</text>);
    // The inner rate, under the line.
    if (inner) {
      const below = project("vertical", line - 3.4, mid);
      lines.push(<text key="ia" x={below.x} y={below.y} textAnchor="middle" fontSize="3.2" fontWeight="600" fill={A_COLOR}>{pct(inner[i], 0)}</text>);
    }
    return (
      <g key={i}>
        {vb_ === undefined
          ? rect(va, lo, hi, A_COLOR, inner?.[i])
          : <>{rect(va, mid + 0.35, hi, A_COLOR)}{rect(vb_, lo, mid - 0.35, B_COLOR)}</>}
        {lines}
      </g>
    );
  });
  return (
    <figure className={`flex w-full flex-col gap-1.5 ${className}`}>
      <figcaption className="text-[14px] font-medium text-ink">{title}</figcaption>
      <Pitch
        orientation="vertical"
        viewBox={vb}
        title={`${title}: ${LANES_LEFT_TO_RIGHT.map((i) => `${LANE_SHORT[i]} ${pct(a[i], 0)}`).join(", ")}`}
        lineColor="var(--color-ink)"
        lineOpacity={0.3}
        underlay={
          <g>
            {ys.slice(1, -1).map((y) => {
              const p0 = project("vertical", from, y);
              const p1 = project("vertical", to, y);
              return <line key={y} x1={p0.x} y1={p0.y} x2={p1.x} y2={p1.y} stroke="var(--color-ink)" strokeOpacity="0.22" strokeWidth="0.3" strokeDasharray="1.2 1" />;
            })}
          </g>
        }
      >
        {lanes}
      </Pitch>
      <div className="grid text-center text-[11px] leading-tight text-slate" style={{ gridTemplateColumns: "2.5fr 13.84fr 11fr 18.32fr 11fr 13.84fr 2.5fr" }}>
        <span />
        {LANES_LEFT_TO_RIGHT.map((i) => <span key={i}>{LANE_SHORT[i]}</span>)}
        <span />
      </div>
      {inner && (
        <p className="mt-1 flex flex-wrap items-center gap-x-4 gap-y-1 text-[12px] text-slate">
          <span className="flex items-center gap-1.5">
            <span className="inline-block h-2.5 w-2.5 rounded-[2px]" style={{ background: "color-mix(in srgb, var(--color-team) 30%, white)" }} />
            Barra: parte de las entradas por ese carril
          </span>
          <span className="flex items-center gap-1.5">
            <span className="inline-block h-2.5 w-2.5 rounded-[2px] bg-team" />
            {innerLabel}
          </span>
        </p>
      )}
    </figure>
  );
}

// ─── the 30-zone heat pitch ─────────────────────────────────────────────────

const toShares = (v: number[]) => {
  const s = v.reduce((a, b) => a + b, 0) || 1;
  return v.map((x) => (100 * x) / s);
};

const thirdsOf = (s: number[]) => [0, 1, 2].map((t) => s.slice(t * 10, t * 10 + 10).reduce((a, b) => a + b, 0));
const lanesOf = (s: number[]) => [0, 1, 2, 3, 4].map((c) => s.filter((_, i) => i % 5 === c).reduce((a, b) => a + b, 0));
const THIRD_NAME = ["Tercio propio", "Tercio medio", "Último tercio"];
/** Channel 0 is the right flank: the bottom of a horizontal pitch. */
const LANE_NAME = ["Banda der.", "Int. der.", "Centro", "Int. izq.", "Banda izq."];

/**
 * A 30-zone heat pitch. With `margins` (review of 16 Nov 2026) the totals by
 * third and by lane are written on the pitch's own axes, under each third and
 * beside each lane, each figure against a short rule marking its span (the
 * bars of the first version were dropped the same day: the numbers suffice).
 */
function HeatPitch({ shares, max, color, title, margins = false }: {
  shares: number[]; max: number; color: string; title: string; margins?: boolean;
}) {
  const th = thirdsOf(shares);
  const ln = lanesOf(shares);
  const ys = ZONE_Y_BOUNDARIES;
  const label = margins
    ? `${title}. Por tercios: ${th.map((v, i) => `${THIRD_NAME[i]} ${pct(v, 0)}`).join(", ")}. Por carriles: ${ln.map((v, i) => `${LANE_NAME[i]} ${pct(v, 0)}`).join(", ")}.`
    : title;
  return (
    <Pitch
      title={label}
      viewBox={margins ? "-2 -2 123 79" : undefined}
      lineColor="var(--color-ink)"
      lineOpacity={0.5}
      cased
      underlay={
        <g fill={color}>
          {ZONE_IDS.map((id, i) => {
            const r = zoneRect("horizontal", id);
            return <rect key={id} x={r.x} y={r.y} width={r.width} height={r.height} fillOpacity={heatOpacity(shares[i], max)} />;
          })}
        </g>
      }
    >
      {ZONE_IDS.map((id, i) => {
        const r = zoneRect("horizontal", id);
        return shares[i] >= 2.5 ? (
          <text key={id} x={r.x + r.width / 2} y={r.y + r.height / 2 + 1.3} textAnchor="middle" fontSize="3.4" fill={heatOpacity(shares[i], max) > 0.5 ? "#fff" : "var(--color-ink)"}>
            {dec(shares[i], 0)}
          </text>
        ) : null;
      })}
      {margins && (
        <g aria-hidden="true">
          {th.map((v, t) => (
            <g key={`t${t}`}>
              <line x1={35 * t + 1.5} x2={35 * t + 33.5} y1={70.6} y2={70.6} stroke="var(--color-chalk)" strokeWidth="0.5" strokeLinecap="round" />
              <text x={35 * t + 17.5} y={74.6} textAnchor="middle" fontSize="3" fill="var(--color-ink)">
                <tspan fontWeight="600">{pct(v, 0)}</tspan> <tspan fill="var(--color-slate)">{THIRD_NAME[t].toLowerCase()}</tspan>
              </text>
            </g>
          ))}
          {ln.map((v, c) => {
            const yMid = 68 - (ys[c] + ys[c + 1]) / 2;
            return (
              <g key={`c${c}`}>
                <line x1={107.2} x2={107.2} y1={68 - ys[c + 1] + 1.5} y2={68 - ys[c] - 1.5} stroke="var(--color-chalk)" strokeWidth="0.5" strokeLinecap="round" />
                <text x={108.6} y={yMid - 0.2} fontSize="3" fontWeight="600" fill="var(--color-ink)">{pct(v, 0)}</text>
                <text x={108.6} y={yMid + 3} fontSize="2.4" fill="var(--color-slate)">{LANE_NAME[c]}</text>
              </g>
            );
          })}
        </g>
      )}
    </Pitch>
  );
}

/** A filter for a zone map: a named subset of the events, A's and B's maps. */
export interface ZoneLayer {
  key: string;
  label: string;
  /** Pills of one group sit together under its name ("Longitud", "Dirección"). */
  group: string;
  a: number[];
  b?: number[];
  /** Fills "% de {noun}" in the caption. */
  noun: string;
}

/** A zone map for A; in comparison, A and B on one scale, or their difference. */
export function ZoneCompare({ title, a, b, layers, allNoun = "los eventos de la muestra" }: {
  title: string;
  a: number[];
  b?: number[];
  /** Optional filters over the same events (block 1.4: pass length, direction, progressive). */
  layers?: ZoneLayer[];
  /** What `a` counts, for the caption: "los pases", "las recuperaciones". */
  allNoun?: string;
}) {
  const [diff, setDiff] = useState(false);
  const [layerKey, setLayerKey] = useState<string | null>(null);
  const layer = layers?.find((l) => l.key === layerKey) ?? null;
  const la = layer ? layer.a : a;
  const lb = layer ? layer.b : b;
  const noun = layer ? layer.noun : allNoun;
  const sa = toShares(la);
  const sb = lb ? toShares(lb) : null;
  const max = Math.max(...sa, ...(sb ?? []));
  const caption = `Cada número: % de ${noun} en esa zona; en los bordes, el total de cada tercio (abajo) y de cada carril (a la derecha). El ataque va hacia la derecha; la banda derecha queda abajo.`;

  // Review of 16 Nov 2026: the map can be narrowed to one kind of pass.
  const groups = layers ? [...new Set(layers.map((l) => l.group))] : [];
  const pill = (key: string | null, text: string) => (
    <button key={key ?? "all"} type="button" aria-pressed={layerKey === key} onClick={() => setLayerKey(key)}
      className={`rounded-pill px-3 py-1 text-[13px] font-semibold ${layerKey === key ? "bg-team text-white" : "bg-white text-team hover:bg-chalk"}`}>
      {text}
    </button>
  );
  const filters = layers && (
    <div className="flex flex-wrap items-center gap-x-5 gap-y-2" role="group" aria-label="Qué pases mostrar">
      {pill(null, "Todos")}
      {groups.map((g) => (
        <span key={g} className="flex flex-wrap items-center gap-1.5">
          <span className="text-[12px] font-medium text-slate">{g}</span>
          {layers.filter((l) => l.group === g).map((l) => pill(l.key, l.label))}
        </span>
      ))}
    </div>
  );

  if (!sb) {
    return (
      <div className="flex flex-col gap-3">
        {filters}
        <div className="mx-auto w-full max-w-[900px]">
          <HeatPitch shares={sa} max={max} color={A_COLOR} title={layer ? `${title}: ${layer.label.toLowerCase()}` : title} margins />
          <p className="mt-1 text-[12px] text-slate">{caption}</p>
        </div>
      </div>
    );
  }
  const d = sa.map((v, i) => v - sb[i]);
  const dmax = Math.max(...d.map(Math.abs), 1e-9);
  return (
    <div className="flex flex-col gap-3">
      {filters}
      <div className="flex gap-1 self-start rounded-pill bg-panel-deep p-1">
        {[false, true].map((v) => (
          <button key={String(v)} type="button" aria-pressed={diff === v} onClick={() => setDiff(v)}
            className={`rounded-pill px-3 py-1 text-[13px] font-semibold ${diff === v ? "bg-team text-white" : "text-team hover:bg-chalk"}`}>
            {v ? "Diferencia A − B" : "Lado a lado"}
          </button>
        ))}
      </div>
      {!diff ? (
        <div className="grid gap-4 md:grid-cols-2">
          <div><p className="mb-1 flex items-center gap-2 text-[13px] text-slate"><SampleDot which="A" /> Muestra A</p><HeatPitch shares={sa} max={max} color={A_COLOR} title={`${title}, muestra A`} margins /></div>
          <div><p className="mb-1 flex items-center gap-2 text-[13px] text-slate"><SampleDot which="B" /> Muestra B</p><HeatPitch shares={sb} max={max} color={B_COLOR} title={`${title}, muestra B`} margins /></div>
          <p className="text-[12px] text-slate md:col-span-2">{caption}</p>
        </div>
      ) : (
        <div className="md:max-w-[70%]">
          <Pitch title={`${title}, diferencia`} lineColor="var(--color-ink)" lineOpacity={0.5} cased
            underlay={
              <g>
                {ZONE_IDS.map((id, i) => {
                  const r = zoneRect("horizontal", id);
                  return <rect key={id} x={r.x} y={r.y} width={r.width} height={r.height} fill={d[i] >= 0 ? A_COLOR : B_COLOR} fillOpacity={0.06 + (0.8 * Math.abs(d[i])) / dmax} />;
                })}
              </g>
            }
          >
            {ZONE_IDS.map((id, i) => {
              const r = zoneRect("horizontal", id);
              return Math.abs(d[i]) >= 0.4 ? (
                <text key={id} x={r.x + r.width / 2} y={r.y + r.height / 2 + 1.3} textAnchor="middle" fontSize="3.2" fill={Math.abs(d[i]) / dmax > 0.55 ? "#fff" : "var(--color-ink)"}>
                  {signed(d[i], 1)}
                </text>
              ) : null;
            })}
          </Pitch>
          <p className="mt-2 text-[12px] text-slate">Puntos porcentuales: azul, la zona pesa más en A; malva, más en B.</p>
        </div>
      )}
    </div>
  );
}

// ─── scatter of the clubs ────────────────────────────────────────────────

/**
 * The clubs on two axes. Team analysis (`crests`): every club as its
 * crest, the Espanyol's on a blue ring. Comparison: the others as chalk
 * dots and the two samples as the A / B balls, joined by a dashed line.
 */
export function Scatter({ title, league, a, b, xLabel, yLabel, xFmt, yFmt, invertY = false, quadrants, crests = false }: {
  title: string;
  /** `note`: what a figure rests on ("90 tiros"), said beside it. */
  league: { x: number; y: number; note?: string; club: string; crest: string | null }[];
  a: { x: number; y: number; note?: string } | null;
  b?: { x: number; y: number; note?: string } | null;
  xLabel: string;
  yLabel: string;
  xFmt: (v: number) => string;
  yFmt: (v: number) => string;
  invertY?: boolean;
  /** Corners: top left, top right, bottom left, bottom right; "" leaves one empty. */
  quadrants?: [string, string, string, string];
  crests?: boolean;
}) {
  // Review of 16 Nov 2026: the plot fills the height its card is given (next
  // to a taller block in a two-column row). The viewBox stays 100 wide and
  // takes the box's height, so crests and text keep their size; alone, the
  // box keeps its 100:66 ratio.
  const [H, setH] = useState(66);
  const { league: ref } = useLab();
  const ownCrest = ref.clubs.find((c) => c.abbr === CLUB)?.crest;
  const box = useRef<HTMLDivElement>(null);
  useEffect(() => {
    const el = box.current;
    if (!el) return;
    const ro = new ResizeObserver(([e]) => {
      const { width, height } = e.contentRect;
      if (width > 0) setH(Math.min(100, Math.max(66, Math.round((100 * height) / width))));
    });
    ro.observe(el);
    return () => ro.disconnect();
  }, []);
  const pts = [...league, ...(a ? [a] : []), ...(b ? [b] : [])];
  const [x0, x1] = [Math.min(...pts.map((p) => p.x)), Math.max(...pts.map((p) => p.x))];
  const [y0, y1] = [Math.min(...pts.map((p) => p.y)), Math.max(...pts.map((p) => p.y))];
  const padX = (x1 - x0) * 0.12 || 1;
  const padY = (y1 - y0) * 0.14 || 1;
  const sx = (v: number) => 8 + (84 * (v - x0 + padX)) / (x1 - x0 + 2 * padX);
  const syRaw = (v: number) => 7 + ((H - 14) * (v - y0 + padY)) / (y1 - y0 + 2 * padY);
  const sy = (v: number) => (invertY ? syRaw(v) : H - syRaw(v));
  const mx = league.reduce((s, p) => s + p.x, 0) / league.length;
  const my = league.reduce((s, p) => s + p.y, 0) / league.length;
  const C = 4.6;
  const noted = (p: { note?: string }) => (p.note ? ` (${p.note})` : "");
  return (
    <figure className="flex grow flex-col">
      <figcaption className="mb-2 text-[14px] font-medium text-ink">{title}</figcaption>
      <div className="grid grow grid-cols-[auto_minmax(0,1fr)] grid-rows-[1fr_auto] gap-x-1.5 gap-y-1 text-[13px] text-slate">
      <span className="rotate-180 text-center [writing-mode:vertical-rl]">{yLabel} {invertY ? "(arriba, menos)" : "→"}</span>
      <div ref={box} className="relative aspect-[100/66] w-full self-stretch">
      <svg viewBox={`0 0 100 ${H}`} className="absolute inset-0 h-full w-full rounded-row bg-white" role="img" aria-label={title}>
        {/* The means, unnamed on the plot (1 Jan 2027): the caption says what the lines are. */}
        <line x1={sx(mx)} y1="3" x2={sx(mx)} y2={H - 3} stroke="var(--color-slate)" strokeOpacity="0.45" strokeWidth="0.25" strokeDasharray="1 1" />
        <line x1="5" y1={sy(my)} x2="95" y2={sy(my)} stroke="var(--color-slate)" strokeOpacity="0.45" strokeWidth="0.25" strokeDasharray="1 1" />
        {quadrants && (
          <g fontSize="2.6" fill="var(--color-slate)">
            <text x="9" y="6">{quadrants[0]}</text>
            <text x="91" y="6" textAnchor="end">{quadrants[1]}</text>
            <text x="9" y={H - 3}>{quadrants[2]}</text>
            <text x="91" y={H - 3} textAnchor="end">{quadrants[3]}</text>
          </g>
        )}
        {crests ? (
          <>
            {league.map((p) => (
              <g key={p.club}>
                <title>{`${p.club}: ${xFmt(p.x)} · ${yFmt(p.y)}${noted(p)}`}</title>
                <image href={p.crest ?? undefined} x={sx(p.x) - C / 2} y={sy(p.y) - C / 2} width={C} height={C} />
              </g>
            ))}
            {a && (
              <g>
                <title>{`Espanyol: ${xFmt(a.x)} · ${yFmt(a.y)}`}</title>
                <circle cx={sx(a.x)} cy={sy(a.y)} r={C * 0.78} fill="#fff" stroke={A_COLOR} strokeWidth="0.6" />
                <image href={ownCrest ?? undefined} x={sx(a.x) - C * 0.6} y={sy(a.y) - C * 0.6} width={C * 1.2} height={C * 1.2} />
              </g>
            )}
          </>
        ) : (
          <>
            {league.map((p) => <circle key={p.club} cx={sx(p.x)} cy={sy(p.y)} r="1.3" fill="var(--color-chalk)"><title>{p.club}</title></circle>)}
            {a && b && <line x1={sx(b.x)} y1={sy(b.y)} x2={sx(a.x)} y2={sy(a.y)} stroke="var(--color-slate)" strokeWidth="0.3" strokeDasharray="0.8 0.8" />}
            {b && <circle cx={sx(b.x)} cy={sy(b.y)} r="2.2" fill={B_COLOR} />}
            {a && <circle cx={sx(a.x)} cy={sy(a.y)} r="2.2" fill={A_COLOR} />}
          </>
        )}
      </svg>
      </div>
      <span className="col-start-2 text-center">{xLabel} →</span>
      </div>
      <p className="mt-2 flex flex-wrap gap-x-5 gap-y-1 text-[13px] text-ink">
        {([["A", a], ["B", b]] as const).map(([which, p]) => p && (
          <span key={which}><span className="font-semibold" style={{ color: which === "A" ? A_COLOR : B_COLOR }}>{b ? which : "Espanyol"}</span> {xFmt(p.x)} {xLabel} · {yFmt(p.y)} {yLabel}{noted(p)}</span>
        ))}
      </p>
      <p className="text-[12px] text-slate">
        {crests
          ? `Los ${league.length + 1} clubes por su escudo; el del Espanyol, sobre el anillo azul. Los demás, con toda la temporada. Pasa el ratón por un escudo para ver sus cifras.`
          : `Puntos grises: los otros ${league.length} clubes, con toda la temporada.`}
        {" "}Las líneas discontinuas son la media de los demás clubes.
      </p>
    </figure>
  );
}

// ─── the season path ────────────────────────────────────────────────────────

interface Series {
  key: string;
  values: (number | null)[];
  color: string;
  dash?: string;
  width?: number;
  /** Fill between the line and zero, at this opacity. */
  area?: number;
  end: string;
}

const cumsum = (xs: number[]) => xs.reduce<number[]>((acc, v) => [...acc, (acc.at(-1) ?? 0) + v], [0]);
/** Points per match so far; null for the first two (one result swings 0 to 3). */
const runningMean = (xs: number[]) => xs.map((_, i) => (i < 2 ? null : xs.slice(0, i + 1).reduce((a, b) => a + b, 0) / (i + 1)));
const rolling = (xs: number[], k = 5) =>
  xs.map((_, i) => (i < 2 ? null : xs.slice(Math.max(0, i - k + 1), i + 1).reduce((a, b) => a + b, 0) / Math.min(k, i + 1)));

function niceStep(span: number): number {
  const raw = span / 4;
  const mag = 10 ** Math.floor(Math.log10(raw || 1));
  return [1, 2, 2.5, 5, 10].map((m) => m * mag).find((s) => s >= raw) ?? raw;
}

/**
 * A line chart in HTML-sized type: the SVG stretches (non-scaling strokes,
 * no circles), and every label, tick and end value is HTML placed in % of
 * the plot, so the type stays at real pixel sizes at every width.
 */
function PathChart({ slots, centred, series, bars, barWidth = 0.5, y0, y1, ticks, tickFmt, dividers, label }: {
  slots: number;
  centred: boolean;
  series: Series[];
  bars?: { v: number; color: string }[];
  /** Bar width as a share of its slot (default 0.5). */
  barWidth?: number;
  y0: number;
  y1: number;
  ticks: number[];
  tickFmt: (v: number) => string;
  dividers: { at: number; label: string }[];
  label: string;
}) {
  const X = (i: number) => (centred ? (100 * (i + 0.5)) / slots : slots <= 1 ? 50 : (100 * i) / (slots - 1));
  const Y = (v: number) => 100 - (100 * (v - y0)) / (y1 - y0 || 1);
  const d = (vals: (number | null)[]) => {
    let out = "";
    let pen = false;
    vals.forEach((v, i) => {
      if (v === null) { pen = false; return; }
      out += `${pen ? "L" : "M"}${X(i).toFixed(2)},${Y(v).toFixed(2)} `;
      pen = true;
    });
    return out;
  };
  // End labels, nudged apart so they never overlap.
  const ends = series
    .map((s) => {
      const i = s.values.findLastIndex((v) => v !== null);
      return i < 0 ? null : { key: s.key, color: s.color, text: s.end, x: X(i), y: Y(s.values[i] as number) };
    })
    .filter((e): e is NonNullable<typeof e> => e !== null)
    .sort((p, q) => p.y - q.y);
  for (let i = 1; i < ends.length; i++) ends[i].y = Math.max(ends[i].y, ends[i - 1].y + 9);
  const bw = (100 / slots) * barWidth;
  // Area under a series, closed on zero (or the nearest edge of the axis).
  const base = Y(Math.min(y1, Math.max(y0, 0))).toFixed(2);
  const area = (vals: (number | null)[]) => {
    const idx = vals.flatMap((v, i) => (v === null ? [] : [i]));
    if (idx.length < 2) return "";
    const pts = idx.map((i) => `L${X(i).toFixed(2)},${Y(vals[i] as number).toFixed(2)}`).join(" ");
    return `M${X(idx[0]).toFixed(2)},${base} ${pts} L${X(idx[idx.length - 1]).toFixed(2)},${base} Z`;
  };
  return (
    <div className={`relative ${PLOT_X} h-[240px] lg:h-auto lg:min-h-[190px] lg:grow`}>
      {ticks.map((t) => (
        <span key={t} className="absolute -left-10 w-8 -translate-y-1/2 text-right text-[12px] text-slate" style={{ top: `${Y(t)}%` }}>
          {tickFmt(t)}
        </span>
      ))}
      <svg viewBox="0 0 100 100" preserveAspectRatio="none" className="absolute inset-0 h-full w-full overflow-visible" role="img" aria-label={label}>
        {ticks.map((t) => (
          <line key={t} x1="0" x2="100" y1={Y(t)} y2={Y(t)} stroke={t === 0 ? "var(--color-slate)" : "var(--color-chalk)"} strokeWidth="1" vectorEffect="non-scaling-stroke" />
        ))}
        {dividers.map((dv) => (
          <line key={dv.at} x1={dv.at} x2={dv.at} y1="0" y2="100" stroke="var(--color-slate)" strokeWidth="1" strokeDasharray="3 3" vectorEffect="non-scaling-stroke" />
        ))}
        {bars?.map((b, i) => {
          const top = Y(Math.max(0, b.v));
          const bottom = Y(Math.min(0, b.v));
          return <rect key={i} x={X(i) - bw / 2} y={top} width={bw} height={Math.max(0.6, bottom - top)} fill={b.color} />;
        })}
        {series.filter((s) => s.area).map((s) => (
          <path key={`${s.key}-area`} d={area(s.values)} fill={s.color} fillOpacity={s.area} stroke="none" />
        ))}
        {series.map((s) => (
          <path key={s.key} d={d(s.values)} fill="none" stroke={s.color} strokeWidth={s.width ?? 2.5} strokeDasharray={s.dash} strokeLinejoin="round" strokeLinecap="round" vectorEffect="non-scaling-stroke" />
        ))}
      </svg>
      {dividers.map((dv) => (
        <span key={dv.at} className={`absolute -top-1 ml-1.5 text-[12px] font-medium text-slate ${dv.at > 50 ? "max-sm:-ml-1.5 max-sm:-translate-x-full" : ""}`} style={{ left: `${dv.at}%` }}>{dv.label}</span>
      ))}
      {ends.map((e) => (
        <span key={e.key} className="absolute left-full ml-2 -translate-y-1/2 text-[12px] font-semibold whitespace-nowrap" style={{ top: `${e.y}%`, color: e.color }}>
          {e.text}
        </span>
      ))}
    </div>
  );
}

function LineKey({ color, dash, label }: { color: string; dash?: string; label: string }) {
  return (
    <span className="flex items-center gap-1.5">
      <svg width="22" height="8" aria-hidden="true"><line x1="1" y1="4" x2="21" y2="4" stroke={color} strokeWidth="2.5" strokeDasharray={dash} strokeLinecap="round" /></svg>
      {label}
    </span>
  );
}

function ResultKey() {
  return (
    <span className="flex items-center gap-1.5">
      {[3, 1, 0].map((p) => <span key={p} className="inline-block h-2.5 w-2.5 rounded-[2px]" style={{ background: RESULT_FILL(p) }} />)}
      Debajo, cada partido: victoria, empate, derrota
    </span>
  );
}

/**
 * A token mixed with white: the soft fills of the result strip and the xGD
 * bars (review of 16 Nov 2026: the full verdict colours shouted next to the
 * rest of the page).
 */
const tint = (token: string, p: number) => `color-mix(in srgb, var(--color-${token}) ${p}%, white)`;
const RESULT_FILL = (pts: number) => (pts === 3 ? tint("good", 55) : pts === 1 ? tint("fair-fill", 65) : tint("bad", 50));

/**
 * Block 0.2's charts, one under the other (31 Dec 2026: they were two views of
 * one). Points against xP on top, xGD under it. Team analysis: sums, then each
 * match's xGD as a bar with its rolling mean, and they stretch to the height
 * of the table beside them. Comparison: points per match so far, then the two
 * rolling means.
 */
export function SeasonPath({ a, b }: { a: LabMatch[]; b: LabMatch[] }) {
  const { compare, league } = useLab();
  /** The pace line: points per match of the average club. */
  const ppm = league.all.pts / league.all.matches;
  const xgd = (ms: LabMatch[]) => ms.map((m) => m.xg - m.xga);
  const last = (xs: (number | null)[]) => xs.at(-1) ?? 0;

  if (!compare) {
    const n = a.length;
    const dividers = a.flatMap((m, i) => (i > 0 && m.season !== a[i - 1].season ? [{ at: (100 * i) / n, label: seasonLabel(m.season) }] : []));
    const pts = cumsum(a.map((m) => m.pts));
    const xp = cumsum(a.map((m) => m.xp));
    const pace = pts.map((_, i) => i * ppm);
    const top = Math.max(...pts, ...xp, ...pace, 3);
    const step = niceStep(top);
    const v = xgd(a);
    const r = rolling(v);
    const lim = Math.ceil(Math.max(0.5, ...v.map(Math.abs)) * 2) / 2;
    const ends = (
      <div className={`${PLOT_X} mt-1 flex justify-between text-[12px] text-slate`}>
        <span>J{a[0].md}<span className="max-[380px]:hidden"> · {seasonLabel(a[0].season)}</span></span>
        <span>J{a[n - 1].md}<span className="max-[380px]:hidden"> · {seasonLabel(a[n - 1].season)}</span></span>
      </div>
    );
    return (
      <div className="flex min-w-0 grow flex-col gap-4">
        <PathCard title="Puntos y puntos esperados, acumulados" legend={
          <>
            <LineKey color={A_COLOR} label="Puntos sumados" />
            <LineKey color={A_COLOR} dash="6 4" label="Puntos esperados (xP)" />
            <LineKey color="var(--color-slate)" dash="2 4" label={`Ritmo medio de la liga (${dec(ppm, 2)} por partido)`} />
            <ResultKey />
          </>
        }>
          <PathChart slots={n + 1} centred={false} y0={0} y1={Math.ceil(top / step) * step} tickFmt={(x) => dec(x, step % 1 ? 1 : 0)}
            ticks={Array.from({ length: Math.floor(top / step) + 1 }, (_, i) => i * step)}
            dividers={dividers} label="Puntos acumulados, xP acumulados y ritmo medio de la liga"
            series={[
              { key: "pace", values: pace, color: "var(--color-slate)", dash: "2 4", width: 1.5, end: `Liga ${dec(pace[n], 0)}` },
              { key: "xp", values: xp, color: A_COLOR, dash: "6 4", width: 2, end: `${dec(xp[n], 1)} xP` },
              { key: "pts", values: pts, color: A_COLOR, end: `${dec(pts[n], 0)} pts` },
            ]} />
          <div className={`${PLOT_X} mt-3 flex gap-px max-[380px]:gap-0 sm:gap-[2px]`} aria-hidden="true">
            {a.map((m) => (
              <span key={m.id} className="h-3 flex-1 rounded-[2px]" style={{ background: RESULT_FILL(m.pts) }}
                title={`J${m.md} ${seasonLabel(m.season)} · ${m.opp} (${m.home ? "C" : "F"}) ${m.gf}–${m.ga}`} />
            ))}
          </div>
          {ends}
        </PathCard>
        <PathCard title="Diferencia de xG (xGD), partido a partido" legend={
          <>
            <span>Barras: xGD de cada partido (verde a favor, rojo en contra)</span>
            <LineKey color={A_COLOR} label="Media móvil de 5 partidos" />
          </>
        }>
          <PathChart slots={n} centred y0={-lim} y1={lim} ticks={lim >= 1 ? [-lim, -lim / 2, 0, lim / 2, lim] : [-lim, 0, lim]} tickFmt={(x) => signed(x, lim % 1 ? 2 : 1)}
            dividers={dividers} label="xGD de cada partido y media móvil de cinco" barWidth={0.42}
            bars={v.map((x) => ({ v: x, color: x >= 0 ? tint("good", 32) : tint("bad", 28) }))}
            series={[{ key: "roll", values: r, color: A_COLOR, width: 1.75, area: 0.1, end: `${signed(last(r), 2)} xGD` }]} />
          {ends}
        </PathCard>
      </div>
    );
  }

  const slots = Math.max(a.length, b.length);
  const pad = (xs: (number | null)[]) => [...xs, ...new Array(slots - xs.length).fill(null)];
  const so = { a: runningMean(a.map((m) => m.pts)), b: runningMean(b.map((m) => m.pts)), ax: runningMean(a.map((m) => m.xp)), bx: runningMean(b.map((m) => m.xp)) };
  const [ra, rb] = [rolling(xgd(a)), rolling(xgd(b))];
  const lim = Math.ceil(Math.max(0.5, ...[...ra, ...rb].map((x) => Math.abs(x ?? 0))) * 4) / 4;
  const ends = (
    <div className={`${PLOT_X} mt-2 flex justify-between gap-4 text-[12px] text-slate`}>
      <span>Partido 1 de cada muestra (las líneas empiezan en el 3.º: antes, un solo resultado lo mueve todo)</span>
      <span className="shrink-0">Partido {slots}</span>
    </div>
  );
  return (
    <div className="flex min-w-0 grow flex-col gap-4">
      <PathCard title="Puntos y puntos esperados por partido, hasta la fecha" legend={
        <>
          <LineKey color={A_COLOR} label="A: puntos por partido hasta la fecha" />
          <LineKey color={B_COLOR} label="B: lo mismo" />
          <LineKey color="var(--color-slate)" dash="6 4" label="Discontinua: xP por partido de cada una" />
          <LineKey color="var(--color-slate)" dash="2 4" label="Media de la liga" />
        </>
      }>
        <PathChart slots={slots} centred={false} y0={0} y1={3} ticks={[0, 1, 2, 3]} tickFmt={(x) => dec(x, 0)} dividers={[]}
          label="Puntos por partido acumulados de las dos muestras"
          series={[
            { key: "lg", values: new Array(slots).fill(ppm), color: "var(--color-slate)", dash: "2 4", width: 1.5, end: `Liga ${dec(ppm, 2)}` },
            { key: "bxp", values: pad(so.bx), color: B_COLOR, dash: "6 4", width: 2, end: `B ${dec(last(so.bx), 2)} xP` },
            { key: "axp", values: pad(so.ax), color: A_COLOR, dash: "6 4", width: 2, end: `A ${dec(last(so.ax), 2)} xP` },
            { key: "b", values: pad(so.b), color: B_COLOR, end: `B ${dec(last(so.b), 2)} pts` },
            { key: "a", values: pad(so.a), color: A_COLOR, end: `A ${dec(last(so.a), 2)} pts` },
          ]} />
        {ends}
      </PathCard>
      <PathCard title="Diferencia de xG (xGD), media móvil de 5 partidos" legend={
        <>
          <LineKey color={A_COLOR} label="A" />
          <LineKey color={B_COLOR} label="B" />
        </>
      }>
        <PathChart slots={slots} centred={false} y0={-lim} y1={lim} ticks={[-lim, 0, lim]} tickFmt={(x) => signed(x, 2)} dividers={[]}
          label="xGD, media móvil de cinco, de las dos muestras"
          series={[
            { key: "b", values: pad(rb), color: B_COLOR, width: 1.75, end: `B ${signed(last(rb), 2)}` },
            { key: "a", values: pad(ra), color: A_COLOR, width: 1.75, area: 0.1, end: `A ${signed(last(ra), 2)}` },
          ]} />
        {ends}
      </PathCard>
    </div>
  );
}

/** What lines up with a `PathChart`'s plot: its tick and end-label margins. */
const PLOT_X = "mr-[4.75rem] ml-10 sm:mr-[6.5rem]";

function PathCard({ title, legend, children }: { title: string; legend: ReactNode; children: ReactNode }) {
  return (
    <figure className="flex min-w-0 grow flex-col rounded-row bg-white px-3 pt-4 pb-3 sm:px-5">
      <figcaption className="mb-5 text-[14px] font-medium text-ink">{title}</figcaption>
      {children}
      <div className="mt-3 flex flex-wrap gap-x-5 gap-y-1 text-[12px] text-slate">{legend}</div>
    </figure>
  );
}

// ─── fases del juego: the phase Sankey (1.7) and the phase grid (1.15) ──────

type FlowKind = "est" | "fast" | "start" | "end" | "shot" | "noshot";
interface FlowNode { id: string; col: number; kind: FlowKind; label: string; v: number }
interface FlowLink { from: string; to: string; v: number }

const FLOW_COLUMNS = ["Tercio propio", "Tercio medio", "Último tercio", "Final"];

/** Nodes in drawing order (top to bottom within a column) and the links between them. */
function flowGraph(f: PhaseFlow): { nodes: FlowNode[]; links: FlowLink[]; n: number } {
  const t = flowNodes(f);
  const nodes: FlowNode[] = [
    { id: "o0", col: 0, kind: "est", label: "Asentada", v: t.own[0] },
    { id: "o1", col: 0, kind: "fast", label: "Rápida", v: t.own[1] },
    { id: "sm", col: 0, kind: "start", label: "Empieza en el medio", v: t.midStart },
    { id: "m0", col: 1, kind: "est", label: "Asentada", v: t.mid[0] },
    { id: "m1", col: 1, kind: "fast", label: "Rápida", v: t.mid[1] },
    { id: "eo", col: 1, kind: "end", label: "Se acaba en su tercio", v: t.endOwn },
    { id: "sf", col: 1, kind: "start", label: "Empieza arriba", v: t.finalStart },
    { id: "f0", col: 2, kind: "est", label: "Asentada", v: t.fin[0] },
    { id: "f1", col: 2, kind: "fast", label: "Rápida", v: t.fin[1] },
    { id: "em", col: 2, kind: "end", label: "Se acaba en el medio", v: t.endMid },
    { id: "sh", col: 3, kind: "shot", label: "Tiro", v: t.shot },
    { id: "ns", col: 3, kind: "noshot", label: "Sin tiro", v: t.noShot },
  ];
  const to = (from: string, targets: string[], row: number[]): FlowLink[] => targets.map((id, k) => ({ from, to: id, v: row[k] }));
  const links = [
    ...to("o0", ["m0", "m1", "eo"], f.ownTo[0]),
    ...to("o1", ["m0", "m1", "eo"], f.ownTo[1]),
    ...to("sm", ["m0", "m1"], f.midStart),
    ...to("m0", ["f0", "f1", "em"], f.midTo[0]),
    ...to("m1", ["f0", "f1", "em"], f.midTo[1]),
    ...to("sf", ["f0", "f1"], f.finalStart),
    ...to("f0", ["sh", "ns"], f.finalTo[0]),
    ...to("f1", ["sh", "ns"], f.finalTo[1]),
  ].filter((l) => l.v > 0);
  return { nodes: nodes.filter((d) => d.v > 0), links, n: t.n };
}

/** A node's name with its place, for the readout: "Asentada en el tercio medio". */
const FLOW_PLACE = ["en su tercio", "en el tercio medio", "en el último tercio", ""];
const fullName = (d: FlowNode) => (d.kind === "est" || d.kind === "fast" ? `${d.label} ${FLOW_PLACE[d.col]}` : d.label);

type FlowFocus = { kind: "link"; i: number } | { kind: "node"; id: string } | null;

/**
 * One Sankey of the fases del juego, left to right as the attack goes: in
 * each third the possession is asentada or rápida, or it ends there; the
 * last column is whether it ends in a shot. Hand-rolled (four columns, a
 * dozen nodes): a layout library would be heavier than the drawing.
 *
 * Review of 16 Dec 2026 (the author): hovering a link or a node opens its
 * distribution in the white readout under the chart (where the possessions
 * of the link's source go, the hovered exit marked; for an end node, where
 * they come from). The links are one roving tab stop, arrows move between
 * them, Escape leaves: the keyboard model of MatchMap, without the click.
 */
function FlowChart({ flow, color }: { flow: PhaseFlow; color: string }) {
  const W = 760;
  const TOP = 26;
  const H = 300;
  const NODE_W = 96;
  const GAP = 10;
  const colX = (c: number) => c * ((W - NODE_W) / 3);
  const { nodes, links, n } = flowGraph(flow);
  const per100 = (v: number) => Math.round((100 * v) / (n || 1));
  const [focus, setFocus] = useState<FlowFocus>(null);
  const [stop, setStop] = useState(0);
  const refs = useRef<(SVGPathElement | null)[]>([]);

  // One scale for every column, set by the column that needs the most room.
  const k = Math.min(...[0, 1, 2, 3].map((c) => {
    const col = nodes.filter((d) => d.col === c);
    const total = col.reduce((a, d) => a + d.v, 0);
    return total ? (H - GAP * (col.length - 1)) / total : Infinity;
  }));
  const pos = new Map<string, { x: number; y: number; h: number; node: FlowNode }>();
  for (const c of [0, 1, 2, 3]) {
    let y = TOP;
    for (const d of nodes.filter((d) => d.col === c)) {
      const h = Math.max(1.5, d.v * k);
      pos.set(d.id, { x: colX(c), y, h, node: d });
      y += h + GAP;
    }
  }
  const node = (id: string) => pos.get(id)!.node;

  const tone = (kind: FlowKind) =>
    kind === "est" ? color
      : kind === "fast" ? `color-mix(in srgb, ${color} 42%, white)`
        : kind === "start" ? "var(--color-panel-deep)"
          : kind === "shot" ? "var(--color-ink)"
            : "var(--color-chalk)";
  const ink = (kind: FlowKind) => (kind === "est" || kind === "shot" ? "white" : "var(--color-ink)");
  const isSink = (d: FlowNode) => d.kind === "end" || d.kind === "noshot";

  /** Is link i part of what is in focus (the link itself, or any link of the node)? */
  const lit = (i: number) =>
    focus === null ? null
      : focus.kind === "link" ? focus.i === i
        : links[i].from === focus.id || links[i].to === focus.id;
  const describe = (l: FlowLink) => {
    const out = node(l.from).v;
    return `${fullName(node(l.from))} → ${fullName(node(l.to))}: ${per100(l.v)} de ${per100(out)}, de cada 100 posesiones; el ${pct((100 * l.v) / (out || 1), 0)}`;
  };
  const move = (i: number) => {
    const j = (i + links.length) % links.length;
    setStop(j);
    refs.current[j]?.focus();
  };
  const onKey = (e: KeyboardEvent<SVGPathElement>, i: number) => {
    if (e.key === "ArrowRight" || e.key === "ArrowDown") { e.preventDefault(); move(i + 1); }
    else if (e.key === "ArrowLeft" || e.key === "ArrowUp") { e.preventDefault(); move(i - 1); }
    else if (e.key === "Home") { e.preventDefault(); move(0); }
    else if (e.key === "End") { e.preventDefault(); move(links.length - 1); }
    else if (e.key === "Escape") { setFocus(null); e.currentTarget.blur(); }
  };

  // Ribbons: leave a node in its targets' order, arrive in their sources' order.
  const outY = new Map<string, number>();
  const inY = new Map<string, number>();
  const ribbons = links.map((l, i) => {
    const s = pos.get(l.from)!;
    const t = pos.get(l.to)!;
    const h = l.v * k;
    const y0 = outY.get(l.from) ?? s.y;
    const y1 = inY.get(l.to) ?? t.y;
    outY.set(l.from, y0 + h);
    inY.set(l.to, y1 + h);
    const x0 = s.x + NODE_W;
    const x1 = t.x;
    const xm = (x0 + x1) / 2;
    const sink = isSink(t.node);
    const on = lit(i);
    const fill = sink ? (on ? "var(--color-slate)" : "var(--color-chalk)") : tone(s.node.kind);
    const rest = sink ? 0.55 : s.node.kind === "start" ? 0.9 : 0.3;
    const opacity = on === null ? rest : on ? (sink ? 0.45 : s.node.kind === "start" ? 1 : 0.7) : rest * 0.35;
    return (
      <path key={`${l.from}-${l.to}`} ref={(el) => { refs.current[i] = el; }}
        d={`M${x0},${y0} C${xm},${y0} ${xm},${y1} ${x1},${y1} L${x1},${y1 + h} C${xm},${y1 + h} ${xm},${y0 + h} ${x0},${y0 + h} Z`}
        fill={fill} fillOpacity={opacity}
        stroke={focus?.kind === "link" && focus.i === i ? color : "none"} strokeWidth="1.5"
        role="button" tabIndex={i === stop ? 0 : -1} aria-label={describe(l)}
        className="cursor-pointer outline-none"
        onMouseEnter={() => setFocus({ kind: "link", i })}
        onFocus={() => { setStop(i); setFocus({ kind: "link", i }); }}
        onKeyDown={(e) => onKey(e, i)} />
    );
  });

  const halo = { stroke: "white", strokeWidth: 3, paintOrder: "stroke" as const, strokeLinejoin: "round" as const };
  const summary = FLOW_COLUMNS.slice(0, 3).map((name, c) =>
    `${name}: ${nodes.filter((d) => d.col === c).map((d) => `${d.label.toLowerCase()} ${per100(d.v)}`).join(", ")}`,
  ).join("; ") + `; tiro ${per100(nodes.find((d) => d.id === "sh")?.v ?? 0)}`;

  // The readout: one node's distribution. A link reads its source's exits;
  // a node reads its exits, or (an end node, a shot) where it comes from.
  const readout = (() => {
    if (!focus) return null;
    const hereId = focus.kind === "link" ? links[focus.i].from : focus.id;
    const here = node(hereId);
    const outgoing = links.filter((l) => l.from === hereId);
    const incoming = outgoing.length === 0;
    const rows = incoming ? links.filter((l) => l.to === hereId) : outgoing;
    const total = rows.reduce((a, l) => a + l.v, 0) || 1;
    const marked = focus.kind === "link" ? links[focus.i] : null;
    const target = marked ? node(marked.to) : null;
    const inflow = target ? links.filter((l) => l.to === target.id).reduce((a, l) => a + l.v, 0) : 0;
    return {
      title: incoming ? `${fullName(here)}: de dónde vienen` : `${fullName(here)}: adónde van`,
      lead: `${per100(here.v)} de cada 100 posesiones. De esas ${per100(here.v)}${incoming ? ", vienen" : ""}:`,
      rows: rows.map((l) => ({
        key: `${l.from}-${l.to}`,
        name: fullName(node(incoming ? l.from : l.to)),
        n: per100(l.v),
        share: (100 * l.v) / total,
        on: marked === l,
      })),
      note: marked && target && !isSink(target) && target.kind !== "shot"
        ? `Y son el ${pct((100 * marked.v) / (inflow || 1), 0)} de todas las que llegan a «${fullName(target)}».`
        : marked && target?.kind === "shot" ? `Y son el ${pct((100 * marked.v) / (inflow || 1), 0)} de los tiros.` : null,
    };
  })();

  return (
    <div className="flex flex-col gap-3" onMouseLeave={() => {
      if (!(document.activeElement instanceof SVGPathElement && refs.current.includes(document.activeElement))) setFocus(null);
    }}>
      <svg viewBox={`0 0 ${W} ${TOP + H + 4}`} className="h-auto w-full" role="group"
        aria-label={`Fases del juego, de cada 100 posesiones. ${summary}. Recorre las conexiones con las flechas.`}>
        {FLOW_COLUMNS.map((name, c) => (
          <text key={name} x={colX(c)} y="13" fontSize="13" fontWeight="600" fill="var(--color-slate)">{name}</text>
        ))}
        {ribbons}
        {[...pos.values()].map(({ x, y, h, node: d }) => {
          const value = per100(d.v);
          const inside = h >= 30 ? "two" : h >= 17 ? "one" : "none";
          const outsideLeft = d.col === 3;
          const dim = focus !== null && !(focus.kind === "node" ? focus.id === d.id : links[focus.i].from === d.id || links[focus.i].to === d.id);
          return (
            <g key={d.id} opacity={dim ? 0.55 : 1} onMouseEnter={() => setFocus({ kind: "node", id: d.id })} className="cursor-default">
              <rect x={x} y={y} width={NODE_W} height={h} rx="3" fill={tone(d.kind)} />
              {inside === "two" && (
                <>
                  <text x={x + 8} y={y + 16} fontSize="12" fill={ink(d.kind)}>{d.label}</text>
                  <text x={x + 8} y={y + 32} fontSize="15" fontWeight="600" fill={ink(d.kind)}>{value}</text>
                </>
              )}
              {inside === "one" && (
                <text x={x + 8} y={y + h / 2 + 4} fontSize="12" fill={ink(d.kind)}>
                  {d.label} <tspan fontWeight="600">{value}</tspan>
                </text>
              )}
              {inside === "none" && (
                <text x={outsideLeft ? x - 6 : x + NODE_W + 6} y={y + h / 2 + 4} textAnchor={outsideLeft ? "end" : "start"}
                  fontSize="11.5" fill="var(--color-ink)" {...halo}>
                  {d.label} <tspan fontWeight="600">{value}</tspan>
                </text>
              )}
            </g>
          );
        })}
      </svg>
      <div aria-live="polite" className="sticky left-0 min-h-[118px] max-w-[560px] rounded-row bg-panel px-4 py-3 text-[13px]">
        {readout ? (
          <div className="flex flex-col gap-1.5">
            <p className="font-semibold text-ink">{readout.title}</p>
            <p className="text-slate">{readout.lead}</p>
            <ul className="flex flex-col gap-1">
              {readout.rows.map((r) => (
                <li key={r.key} className={`grid grid-cols-[minmax(0,13rem)_1fr_1.75rem_3rem] items-center gap-2 ${r.on ? "font-semibold text-ink" : "text-slate"}`}>
                  <span className="truncate">{r.name}</span>
                  <span className="h-1.5 rounded-pill bg-chalk">
                    <span className="block h-full rounded-pill" style={{ width: `${r.share}%`, background: r.on || !readout.rows.some((x) => x.on) ? color : `color-mix(in srgb, ${color} 40%, white)` }} />
                  </span>
                  <span className="text-right text-[15px] font-semibold tabular-nums text-ink">{r.n}</span>
                  <span className="text-right tabular-nums">{pct(r.share, 0)}</span>
                </li>
              ))}
            </ul>
            {readout.note && <p className="text-slate">{readout.note}</p>}
          </div>
        ) : (
          <p className="text-slate">Pasa el ratón por una conexión o una caja (o entra con el tabulador y usa las flechas) para ver cómo se reparten esas posesiones.</p>
        )}
      </div>
    </div>
  );
}

/**
 * The same flow for a phone (31 Dec 2026), where four columns do not fit: per
 * third, how many of every 100 possessions settle or go fast, and in words
 * where they go next.
 */
function FlowSteps({ flow, color }: { flow: PhaseFlow; color: string }) {
  const { nodes, links, n } = flowGraph(flow);
  const per100 = (v: number) => Math.round((100 * v) / (n || 1));
  const of = (id: string) => nodes.find((d) => d.id === id)!;
  const next = (d: FlowNode) => links.filter((l) => l.from === d.id)
    .map((l) => ({ name: d.col < 2 && of(l.to).kind === "end" ? "se acaba ahí" : of(l.to).label.toLowerCase(), v: per100(l.v) }))
    .map((x) => `${x.name} ${x.v}`).join(" · ");
  return (
    <ol className="flex flex-col gap-4 md:hidden">
      {FLOW_COLUMNS.map((name, c) => {
        const here = nodes.filter((d) => (c < 3 ? d.col === c && (d.kind === "est" || d.kind === "fast") : d.kind === "shot"));
        return (
          <li key={name} className="flex flex-col gap-2.5">
            {c < 3 && <h4 className="text-[13px] font-semibold text-slate">{name}</h4>}
            {here.map((d) => (
              <div key={d.id} className="flex flex-col gap-1 text-[14px]">
                <p className="flex items-baseline justify-between gap-3"><span className="font-medium text-ink">{c < 3 ? d.label : "Acaban en tiro"}</span><span className="font-semibold text-ink">{per100(d.v)}</span></p>
                <span aria-hidden="true" className="block h-1.5 rounded-pill bg-chalk">
                  <span className="block h-full rounded-pill" style={{ width: `${per100(d.v)}%`, background: d.kind === "fast" ? `color-mix(in srgb, ${color} 42%, white)` : color }} />
                </span>
                {c < 2 && <p className="text-[13px] text-slate">Después: {next(d)}</p>}
                {c === 2 && <p className="text-[13px] text-slate">Acaba en {next(d)}</p>}
              </div>
            ))}
          </li>
        );
      })}
    </ol>
  );
}

/**
 * Block 1.7. The fases del juego as a flow: of every 100 open-play
 * possessions (3+ actions), how many settle or go fast in each third, where
 * they end, and how many end in a shot. In a comparison, A above B, each
 * on its own 100. Replaces the thirds pitch of 13 Nov 2026 (its reach
 * figures are the left half of this chart and stay as rows beside it).
 */
export function PhaseSankey({ a, b }: { a: PhaseFlow; b?: PhaseFlow }) {
  const chart = (flow: PhaseFlow, color: string) => (
    <div className="rounded-row bg-white p-4 sm:px-5">
      <div className="hidden md:block"><FlowChart flow={flow} color={color} /></div>
      <FlowSteps flow={flow} color={color} />
    </div>
  );
  return (
    <figure className="flex min-w-0 flex-col gap-3">
      {b ? (
        <>
          <div className="flex flex-col gap-1.5"><span className="flex items-center gap-2 text-[13px] font-medium text-ink"><SampleDot which="A" /> Muestra A</span>{chart(a, A_COLOR)}</div>
          <div className="flex flex-col gap-1.5"><span className="flex items-center gap-2 text-[13px] font-medium text-ink"><SampleDot which="B" /> Muestra B</span>{chart(b, B_COLOR)}</div>
        </>
      ) : chart(a, A_COLOR)}
      <figcaption className="text-[12px] text-slate">
        Cifras de cada 100 posesiones en juego abierto con 3 acciones o más; el ataque va hacia la derecha. Asentada: 3 o más pases o conducciones en ese tercio; rápida: menos antes de salir de él. Cuenta la primera visita a cada tercio: un balón devuelto atrás no es otra visita. Gris claro: posesiones que empiezan más arriba (sobre todo recuperaciones) o que se acaban en ese tercio.
      </figcaption>
    </figure>
  );
}

/**
 * The route most possessions take to the final third, in words (31 Dec 2026).
 * Not the most productive one: a route holds a handful of shots a season, and
 * which one pays most changes from one half to the other (split-half under 0.3).
 */
export function CommonRoute() {
  const { A, B } = useLab();
  const said = (routes: number[]) => {
    const all = routes.reduce((s, n) => s + n, 0);
    const reach = routes.map((n, i) => (i % 3 === 2 ? 0 : n));
    const top = reach.indexOf(Math.max(...reach));
    const [own, mid, final] = [Math.floor(top / 9), Math.floor(top / 3) % 3, top % 3];
    const steps = [
      own < 2 && `Empieza en su tercio, ${own ? "lo pasa rápido" : "se asienta en él"}`,
      mid < 2 && (own < 2 ? (mid ? "pasa rápido por el medio" : "se asienta en el medio") : `Empieza en el tercio medio, ${mid ? "lo pasa rápido" : "se asienta en él"}`),
      own < 2 || mid < 2 ? `en el último ${final ? "la juega rápido" : "se asienta"}` : `Empieza en el último tercio y ${final ? "la juega rápido" : "se asienta en él"}`,
    ].filter((x): x is string => !!x);
    const last = steps.pop();
    return <>{steps.length ? `${steps.join(", ")} y ${last}` : last}: <strong className="font-semibold">{dec((100 * reach[top]) / (all || 1), 1)}</strong> de cada 100 posesiones.</>;
  };
  return (
    <div className="flex flex-col gap-1.5 rounded-row bg-white px-4 py-3 text-[14px] text-ink">
      <p className="text-[13px] text-slate">La ruta más habitual hasta el último tercio</p>
      {(B ? [["A", A], ["B", B]] as const : [["A", A]] as const).map(([which, t]) => (
        <p key={which} className="flex items-start gap-2">{B && <SampleDot which={which} />}<span>{said(t.routes)}</span></p>
      ))}
    </div>
  );
}

const PHASE_THIRDS = ["Tercio propio", "Tercio medio", "Último tercio"];
const PHASE_TEMPOS = ["Asentada", "Rápida"];

/** A's grid on the left and B's on the right (review of 22 Dec 2026); one grid in a team analysis. */
function SamplePair({ a, b }: { a: ReactNode; b: ReactNode | null }) {
  if (!b) return a;
  return (
    <div className="grid gap-x-10 gap-y-6 lg:grid-cols-2">
      {([["A", a], ["B", b]] as const).map(([which, grid]) => (
        <div key={which} className="flex min-w-0 flex-col gap-2">
          <p className="flex items-center gap-2 text-[13px] font-medium text-ink"><SampleDot which={which} /> Muestra {which}</p>
          {grid}
        </div>
      ))}
    </div>
  );
}

/** The gap to the other sample, on a tile: "+2,1 pp vs B". */
function TileDelta({ d, vs, color, unit = "pct" }: { d: number | null; vs: "A" | "B"; color?: string; unit?: "pct" | "dec2" }) {
  if (d === null) return null;
  if (Math.abs(d) < (unit === "pct" ? 0.05 : 0.005)) return <span className="text-[12px] leading-tight">igual que {vs}</span>;
  return <span className="text-[12px] leading-tight" style={{ color }}><span className="font-semibold">{fmtDelta(unit, d)}</span> vs {vs}</span>;
}

/** A tile's zone: label over bar, on white so it reads on any shade. */
function PhaseZone({ m, which }: { m: LabMetric; which: "A" | "B" }) {
  const r = useReading(m, which);
  return (
    <span className="flex flex-col gap-1.5 rounded-[10px] bg-white px-1.5 pt-1 pb-2 sm:px-2">
      <ZoneText r={r} which={which} noisy={isNoisy(m)} className="max-w-full self-start px-2 max-sm:px-1.5 max-sm:whitespace-normal" />
      <ZoneBar r={r} />
    </span>
  );
}

/** The same metrics with the league's clubs, under the tiles, when the detail is open. */
function PhaseDetail({ metric }: { metric: "phase_time" | "phase_shot" | "phase_xg" }) {
  const { compare } = useLab();
  if (!useContext(DetailContext)) return null;
  return (
    <ul className="grid gap-x-8 gap-y-3 sm:grid-cols-2">
      {PHASE_GRID.map((p) => <PhaseStrip key={p} m={METRIC[`${metric}_${p}`]} compare={compare} />)}
    </ul>
  );
}

function PhaseStrip({ m, compare }: { m: LabMetric; compare: boolean }) {
  const readings = { A: useReading(m, "A"), B: useReading(m, "B") };
  return (
    <li className="flex flex-col gap-1">
      <span className="flex flex-wrap items-baseline gap-x-2.5 gap-y-1 text-[13px] text-slate">{m.label}{!compare && <ZoneText r={readings.A} noisy={isNoisy(m)} />}</span>
      {(compare ? ["A", "B"] as const : ["A"] as const).map((which) => (
        <Fragment key={which}>
          {compare && <span className="flex items-baseline gap-1.5 text-[13px] font-semibold" style={{ color: which === "A" ? A_COLOR : B_COLOR }}>{which} <ZoneText r={readings[which]} which={which} noisy={isNoisy(m)} /></span>}
          <ClubStrip r={readings[which]} which={which} format={(v) => fmt(m.unit, v)} />
        </Fragment>
      ))}
    </li>
  );
}

/**
 * Block 1.15, "Huella de fases": the share of possession time in each of the
 * six zone × tempo phases, as a grid of thirds (columns, in the order of
 * the attack) by tempo (rows). Tiles are a heat of the share, one scale for
 * all of them, each with its zone; in a comparison a grid per sample, A left and B right, each tile with its gap to the
 * other (review of 22 Dec 2026: both samples in one tile could not be read).
 * Not drawn on a pitch on purpose: a top / bottom split of the pitch would
 * read as the flanks.
 */
export function PhaseGrid({ a, b }: { a: number[]; b?: number[] }) {
  const sa = toShares(a);
  const sb = b ? toShares(b) : null;
  const max = Math.max(...sa, ...(sb ?? []));
  const grid = (s: number[], color: string, other: number[] | null, vs: "A" | "B") => (
    <div className="grid grid-cols-3 gap-1.5 text-[13px] sm:grid-cols-[auto_repeat(3,minmax(0,1fr))] sm:gap-2">
      <span className="hidden sm:block" />
      {PHASE_THIRDS.map((name, c) => (
        <span key={name} className="flex flex-col pb-1 text-slate">
          <span className="font-semibold text-ink">{name}</span>
          <span>{pct(s[2 * c] + s[2 * c + 1], 0)} del tiempo</span>
        </span>
      ))}
      {PHASE_TEMPOS.map((tname, r) => (
        <Fragment key={tname}>
          <span className="col-span-3 flex items-baseline gap-2 pt-1 text-slate sm:col-span-1 sm:flex-col sm:items-start sm:justify-center sm:gap-0 sm:pt-0 sm:pr-2">
            <span className="font-semibold text-ink">{tname}</span>
            <span>{pct(s[r] + s[2 + r] + s[4 + r], 0)}</span>
          </span>
          {PHASE_THIRDS.map((_, c) => {
            const i = 2 * c + r;
            const m = METRIC[`phase_time_${PHASE_GRID[i]}`];
            const strength = Math.round(100 * heatOpacity(s[i], max));
            return (
              <div key={i} role="group" aria-label={m.label} className="flex min-h-[92px] flex-col justify-between gap-1.5 rounded-row p-2 sm:p-3"
                style={{ background: `color-mix(in srgb, ${color} ${strength}%, white)`, color: strength >= 55 ? "white" : "var(--color-ink)" }}>
                <span className="text-[18px] leading-none font-light whitespace-nowrap sm:text-[24px]">{pct(s[i], 1)}</span>
                <PhaseZone m={m} which={vs === "B" ? "A" : "B"} />
                {other && <TileDelta d={s[i] - other[i]} vs={vs} />}
              </div>
            );
          })}
        </Fragment>
      ))}
    </div>
  );
  return (
    <figure className="flex flex-col gap-3">
      <SamplePair a={grid(sa, A_COLOR, sb, "B")} b={sb && grid(sb, B_COLOR, sa, "A")} />
      <PhaseDetail metric="phase_time" />
      <figcaption className="text-[12px] text-slate">
        Parte del tiempo de posesión (juego abierto, posesiones de 3 acciones o más) que pasa en cada fase del juego. Asentada: 3 o más pases o conducciones en el tercio; rápida: menos antes de salir de él. {sb ? "Más oscuro, más tiempo: la misma escala en las dos muestras." : "Más oscuro, más tiempo."}
      </figcaption>
    </figure>
  );
}

const PHASE_VIEWS = [["phase_shot", "% que acaba en tiro"], ["phase_xg", "xG cada 100"]] as const;

/**
 * Block 1.15, second grid: what follows each phase. Same 3 × 2 layout as
 * `PhaseGrid`, so the thirds line up. Opens on the share of the possessions
 * through a phase that end in a shot, which tells clubs apart better than
 * their xG, behind the other button (1 Jan 2027, the author: both figures and
 * a "+0,16 xG" over each third were too much at once). Not a heat: the final
 * third is always the richest, and the shade would only repeat the pitch. In
 * a comparison, a grid per sample, as in `PhaseGrid`.
 */
export function PhaseValueGrid({ a, b }: { a: Totals; b?: Totals | null }) {
  const [view, setView] = useState<(typeof PHASE_VIEWS)[number][0]>("phase_shot");
  const unit = view === "phase_shot" ? "pct" : "dec2";
  /** A whole third: a possession counts once in it, settled or fast. */
  const third = ({ phaseVia: v }: Totals, c: number) => {
    const both = (xs: number[]) => xs[2 * c] + xs[2 * c + 1];
    return both(v.n) ? (100 * both(view === "phase_shot" ? v.shot : v.xg)) / both(v.n) : null;
  };
  const grid = (t: Totals, other: Totals | null | undefined, vs: "A" | "B") => (
    <div className="grid grid-cols-3 gap-1.5 text-[13px] sm:grid-cols-[auto_repeat(3,minmax(0,1fr))] sm:gap-2">
      <span className="hidden sm:block" />
      {PHASE_THIRDS.map((name, c) => (
        <span key={name} className="flex flex-col pb-1 text-slate">
          <span className="font-semibold text-ink">{name}</span>
          <span>{fmt(unit, third(t, c))} en total</span>
        </span>
      ))}
      {PHASE_TEMPOS.map((tname, r) => (
        <Fragment key={tname}>
          <span className="col-span-3 flex flex-col justify-center pt-1 font-semibold text-ink sm:col-span-1 sm:pt-0 sm:pr-2">{tname}</span>
          {PHASE_THIRDS.map((_, c) => {
            const m = METRIC[`${view}_${PHASE_GRID[2 * c + r]}`];
            const v = m.get(t);
            const o = other ? m.get(other) : null;
            const gap = v === null || o === null ? null : v - o;
            return (
              <div key={c} role="group" aria-label={m.label}
                className="flex min-h-[92px] flex-col justify-between gap-1.5 rounded-row bg-white p-2 sm:p-3">
                <span className="text-[18px] leading-none font-light whitespace-nowrap text-ink sm:text-[24px]">{fmt(unit, v)}</span>
                <PhaseZone m={m} which={vs === "B" ? "A" : "B"} />
                {other && <TileDelta d={gap} vs={vs} unit={unit} color={deltaColor(m, gap ?? 0)} />}
              </div>
            );
          })}
        </Fragment>
      ))}
    </div>
  );
  return (
    <>
      <div className="flex flex-wrap items-center justify-between gap-x-4 gap-y-2 lg:min-h-9">
        <h4 className="text-[14px] font-semibold text-ink">Lo que sigue a cada fase</h4>
        <Pills label="Qué muestra cada casilla" value={view} onChange={setView} options={PHASE_VIEWS} />
      </div>
      <figure className="flex flex-col gap-3">
        <SamplePair a={grid(a, b, "B")} b={b ? grid(b, a, "A") : null} />
        <PhaseDetail metric={view} />
        <figcaption className="text-[12px] text-slate">
          {view === "phase_shot"
            ? "De cada 100 posesiones que pasan por esa fase, cuántas acaban en tiro, en esa fase o después."
            : "El xG de los tiros con los que acaban, por cada 100 posesiones que pasan por esa fase. Cambia más de un partido a otro que el porcentaje."}
          {" "}Una posesión cuenta en cada fase por la que pasa, así que las casillas no suman.{b ? " La diferencia va en verde si esa muestra saca más que la otra." : ""}
        </figcaption>
      </figure>
    </>
  );
}

// ─── defensive block height ─────────────────────────────────────────────────

function binQuantile(bins: number[], q: number): number {
  const total = bins.reduce((a, b) => a + b, 0);
  let cum = 0;
  for (let i = 0; i < bins.length; i++) {
    if (cum + bins[i] >= total * q) return i * 5 + (5 * (total * q - cum)) / (bins[i] || 1);
    cum += bins[i];
  }
  return bins.length * 5;
}

export function BlockHeight({ a, b }: { a: Totals; b?: Totals | null }) {
  const lines = (t: Totals, color: string, key: string) => {
    const all = t.lineSum / t.lineN;
    const cb = METRIC.cb_line.get(t) ?? 0;
    const q1 = binQuantile(t.cbBins, 0.25);
    const q3 = binQuantile(t.cbBins, 0.75);
    const off = t.offsideSum / (t.offsideN || 1);
    return (
      <g key={key}>
        <rect x={q1} y="0" width={q3 - q1} height="68" fill={color} fillOpacity="0.1" />
        <line x1={all} y1="0" x2={all} y2="68" stroke={color} strokeWidth="0.8" />
        <line x1={cb} y1="0" x2={cb} y2="68" stroke={color} strokeWidth="0.8" strokeDasharray="2 1.4" />
        <line x1={off} y1="0" x2={off} y2="68" stroke={color} strokeWidth="0.6" strokeDasharray="0.4 1.2" strokeLinecap="round" />
      </g>
    );
  };
  return (
    <div className="flex flex-col gap-3">
      <Pitch title="Altura de las acciones defensivas" underlay={<>{b && lines(b, B_COLOR, "b")}{lines(a, A_COLOR, "a")}</>} />
      <ul className="flex flex-wrap gap-x-5 gap-y-1 text-[13px] text-slate">
        {b && (["A", "B"] as const).map((w) => <li key={w} className="flex items-center gap-1.5"><SampleDot which={w} /> Muestra {w}</li>)}
        <li><Key dash="" /> Todas las acciones defensivas (media)</li>
        <li><Key dash="2 1.4" /> Centrales (media; la banda es el 50% central de sus acciones)</li>
        <li><Key dash="0.4 1.2" /> Fueras de juego provocados</li>
      </ul>
    </div>
  );
}

function Key({ dash }: { dash: string }) {
  return (
    <svg width="22" height="8" className="mr-1 inline" aria-hidden="true">
      <line x1="1" y1="4" x2="21" y2="4" stroke="var(--color-team)" strokeWidth="2" strokeDasharray={dash ? dash.split(" ").map((v) => Number(v) * 2).join(" ") : undefined} />
    </svg>
  );
}

// ─── shots and xG by phase ──────────────────────────────────────────────────


interface TypeSums { shots: number[]; xg: number[]; n: number }

const SET_PIECE_ORDER = ["corner", "free_kick", "throw_in", "direct_free_kick", "penalty"] as const satisfies readonly PlayType[];
const TYPE_GROUPS = [["En juego abierto", OPEN_TYPES], ["A balón parado", SET_PIECE_ORDER]] as const;

/**
 * Blocks 1.13 and 2.5: shots and xG by tipo de jugada, open play first
 * (31 Dec 2026), each group with its sum. `zones` puts each type's shots
 * against the league; `plays` adds how many plays of that type a match has;
 * `onPick` makes the type's name a link to its shots on the map. Each type has
 * its drawing beside the name (`PlayTypeIcon`), from 360px: narrower, two
 * samples do not fit with it.
 */
export function PlayTypeTable({ a, b, plays, zones = false, onPick }: {
  a: TypeSums;
  b?: TypeSums | null;
  plays?: (type: PlayType, which: "A" | "B") => number | null;
  zones?: boolean;
  onPick?: (type: PlayType) => void;
}) {
  const samples = [["A", a, A_COLOR], ...(b ? [["B", b, B_COLOR]] : [])] as ["A" | "B", TypeSums, string][];
  const at = (type: PlayType) => PLAY_TYPES.indexOf(type);
  const maxXg = Math.max(...samples.flatMap(([, s]) => s.xg.map((x) => x / s.n)), 1e-9);
  const figures = (types: readonly PlayType[]) => samples.map(([which, s, color]) => {
    const sum = (of: number[]) => types.reduce((acc, t) => acc + of[at(t)], 0);
    const shots = sum(s.shots);
    return { which, color, shots: shots / s.n, xg: sum(s.xg) / s.n, each: shots ? sum(s.xg) / shots : null };
  });
  const th = "pb-2 pl-3 text-right font-medium";
  /** Padding of a sample's line: A and B sit closer than two types do. */
  const pad = (i: number) => `${i ? "pt-0.5" : "pt-2"} ${i === samples.length - 1 ? "pb-2" : "pb-0.5"}`;
  /** One table row per sample, the name across them, so A and B stay level. */
  const lines = (types: readonly PlayType[], name: ReactNode, type: PlayType | null) => figures(types).map((f, i) => {
    const m = type && zones ? METRIC[`shots_${type}`] : null;
    const n = type && plays ? plays(type, f.which) : null;
    const tone = { color: b ? f.color : undefined };
    return (
      <tr key={f.which} className={`align-top ${i ? "" : "border-t border-chalk"} ${type ? "" : "font-semibold text-ink"}`}>
        {i === 0 && <th scope="row" rowSpan={samples.length} className={`${type ? "pt-2" : "pt-4"} pb-2 text-left ${type ? "font-normal text-ink" : "font-semibold"}`}>{name}</th>}
        {plays && <td className={`${pad(i)} hidden pl-3 text-right text-slate sm:table-cell`}>{type ? (n === null ? "—" : dec(n, 1)) : null}</td>}
        <td className={`${type || i ? pad(i) : "pt-4 pb-2"} pl-3 text-right`}>
          <span className={type ? "font-medium" : ""} style={tone}>{dec(f.shots, 1)}</span>
          {m && <span className="block text-[13px] leading-tight min-[381px]:whitespace-nowrap md:hidden"><MetricZone m={m} which={f.which} /></span>}
        </td>
        {zones && <td className={`${pad(i)} hidden pl-4 md:table-cell`}>{m && <MetricZone m={m} which={f.which} />}</td>}
        <td className={`${type || i ? pad(i) : "pt-4 pb-2"} pl-4 text-right sm:text-left`}>
          {type ? (
            <span className="flex items-center justify-end gap-2 sm:justify-start">
              <span className="hidden h-2 shrink-0 rounded-pill sm:block" style={{ width: `${(62 * f.xg) / maxXg}%`, background: f.color }} />
              <span>{dec(f.xg, 2)}</span>
            </span>
          ) : <span style={tone}>{dec(f.xg, 2)}</span>}
        </td>
        <td className={`${type || i ? pad(i) : "pt-4 pb-2"} hidden pl-3 text-right sm:table-cell ${type ? "text-slate" : ""}`}>{f.each === null ? "—" : dec(f.each, 2)}</td>
      </tr>
    );
  });
  return (
    <div className="rounded-row bg-white p-4 sm:p-5">
      <table className="w-full text-[14px] tabular-nums">
        <thead className="text-[13px] text-slate">
          <tr>
            <th scope="col" className="pb-2 text-left font-medium">Tipo de jugada</th>
            {plays && <th scope="col" className={`${th} hidden sm:table-cell`}>Jugadas</th>}
            <th scope="col" className={th}>Tiros</th>
            {zones && <th scope="col" className="hidden pb-2 pl-4 text-left font-medium md:table-cell">Tiros frente a La Liga</th>}
            <th scope="col" className="pb-2 pl-4 text-right font-medium sm:w-[26%] sm:text-left">xG</th>
            <th scope="col" className={`${th} hidden sm:table-cell`}>xG por tiro</th>
          </tr>
        </thead>
        {TYPE_GROUPS.map(([group, types]) => (
          <tbody key={group}>
            {lines(types, group, null)}
            {types.map((type) => (
              <Fragment key={type}>
                {lines([type], <span className="flex items-start gap-2 sm:gap-2.5"><PlayTypeIcon type={type} className="hidden text-slate min-[360px]:block" />{onPick ? (
                  <button type="button" onClick={() => onPick(type)} aria-label={`${sequenceKind(type)}: ver sus tiros en el mapa`} className="text-left font-medium text-team hover:underline">
                    {sequenceKind(type)}<span aria-hidden="true" className="hidden min-[360px]:inline">{"\u00a0↓"}</span>
                  </button>
                ) : sequenceKind(type)}</span>, type)}
              </Fragment>
            ))}
          </tbody>
        ))}
      </table>
    </div>
  );
}

function MetricZone({ m, which }: { m: LabMetric; which: "A" | "B" }) {
  return <ZoneText r={useReading(m, which)} which={which} noisy={isNoisy(m)} />;
}

// ─── histogram of shares ────────────────────────────────────────────────────

export function Histogram({ title, labels, a, b, highlight = 0 }: { title: string; labels: string[]; a: number[]; b?: number[]; highlight?: number }) {
  const sa = toShares(a);
  const sb = b ? toShares(b) : null;
  const max = Math.max(...sa, ...(sb ?? []), 1e-9);
  return (
    <figure>
      <figcaption className="mb-2 text-[14px] font-medium text-ink">{title}</figcaption>
      <div className="flex h-40 items-end gap-3 rounded-row bg-white px-4 pt-4 pb-2">
        {labels.map((l, i) => (
          <div key={l} className="flex h-full flex-1 flex-col items-center justify-end gap-1">
            <div className="flex w-full flex-1 items-end justify-center gap-1">
              <div className="w-1/3 rounded-t-[6px]" style={{ height: `${(100 * sa[i]) / max}%`, background: A_COLOR, opacity: i === highlight ? 1 : 0.6 }} title={pct(sa[i], 0)} />
              {sb && <div className="w-1/3 rounded-t-[6px]" style={{ height: `${(100 * sb[i]) / max}%`, background: B_COLOR, opacity: i === highlight ? 1 : 0.6 }} title={pct(sb[i], 0)} />}
            </div>
            <span className="text-[12px] text-ink">
              <span style={{ color: A_COLOR }}>{pct(sa[i], 0)}</span>
              {sb && <span className="ml-1" style={{ color: B_COLOR }}>{pct(sb[i], 0)}</span>}
            </span>
            <span className="text-center text-[12px] text-slate">{l}</span>
          </div>
        ))}
      </div>
    </figure>
  );
}

// ─── match state strips ─────────────────────────────────────────────────────

export const STATE_FILL = { w: "var(--color-good)", d: "var(--color-fair-fill)", l: "var(--color-bad)" } as const;

export function StateStrips({ matches, which = "A" }: { matches: LabMatch[]; which?: "A" | "B" }) {
  // One axis for every row: long enough for the latest goal of the sample.
  const end = Math.max(96, ...matches.flatMap((m) => m.goals.map((g) => g.m + 1)));
  return (
    <div className="flex flex-col gap-1">
      {matches.map((m) => {
        const segs: { from: number; to: number; s: "w" | "d" | "l" }[] = [];
        let g = 0;
        let prev = 0;
        for (const goal of m.goals) {
          segs.push({ from: prev, to: goal.m, s: g > 0 ? "w" : g < 0 ? "l" : "d" });
          g += goal.f ? 1 : -1;
          prev = goal.m;
        }
        segs.push({ from: prev, to: end, s: g > 0 ? "w" : g < 0 ? "l" : "d" });
        return (
          <div key={m.id} className="grid grid-cols-[8.5rem_1fr_3rem] items-center gap-3 text-[12px]">
            <span className="truncate text-slate">J{m.md} · {m.opp} {m.home ? "(C)" : "(F)"}</span>
            <svg viewBox={`0 0 ${end} 4`} preserveAspectRatio="none" className="h-3 w-full" aria-label={`Jornada ${m.md}, ${m.gf}-${m.ga}`}>
              {segs.map((s, i) => <rect key={i} x={s.from} y="0" width={Math.max(0, s.to - s.from)} height="4" fill={STATE_FILL[s.s]} fillOpacity="0.75" />)}
              {m.goals.map((goal, i) => <rect key={`g${i}`} x={goal.m - 0.35} y="0" width="0.7" height="4" fill={goal.f ? (which === "B" ? B_COLOR : A_COLOR) : "var(--color-ink)"} />)}
            </svg>
            <span className="text-right text-ink">{m.gf}–{m.ga}</span>
          </div>
        );
      })}
      <p className="mt-2 text-[12px] text-slate">Verde: ganando · ámbar: empatando · rojo: perdiendo. Rayas: goles ({which === "B" ? "malva" : "azul"} a favor, negro en contra).</p>
    </div>
  );
}

// ─── goals by 15-minute band ────────────────────────────────────────────────

/**
 * Block 5.5, one side of it: goals (filled) and xG (outline) by 15-minute
 * band, either for or against. Review of 22 Dec 2026 (the author): the four
 * bars per band of one chart read poorly, so the block draws two of these,
 * "A favor" in the sample's ink (team, or mauve for B) and "En contra" in rival ink, on one shared `max` so
 * a taller bar in either chart is a bigger number. Each bar carries its value.
 */
export function Bands({ title, goals, xg, against = false, color = A_COLOR, max }: {
  title: string;
  goals: number[];
  xg: number[];
  /** Draw in rival ink: the opponent's goals. */
  against?: boolean;
  /** The sample's ink, for its own goals. */
  color?: string;
  /** Shared top of the scale (both sides of a sample). */
  max: number;
}) {
  const labels = ["0–15", "15–30", "30–45", "45–60", "60–75", "75–90+"];
  const ink = against ? "var(--color-rival)" : color;
  const text = against ? "var(--color-rival-ink)" : color;
  const top = Math.max(max, 1e-9);
  const total = goals.reduce((s, v) => s + v, 0);
  const totalXg = xg.reduce((s, v) => s + v, 0);
  const noun = against ? "en contra" : "a favor";
  return (
    <figure>
      <figcaption className="mb-2 flex flex-wrap items-baseline justify-between gap-x-3 text-[14px]">
        <span className="font-medium text-ink">{title}</span>
        <span className="text-slate"><span className="font-semibold" style={{ color: text }}>{total}</span> goles · {dec(totalXg, 1)} xG</span>
      </figcaption>
      <div className="flex h-40 items-end gap-2 rounded-row bg-white px-3 pt-3 pb-2">
        {labels.map((l, i) => (
          <div key={l} className="flex h-full flex-1 flex-col items-center justify-end gap-1"
            role="img" aria-label={`${l}: ${goals[i]} goles y ${dec(xg[i], 1)} xG ${noun}`}>
            <div className="flex w-full flex-1 items-end justify-center gap-1" aria-hidden="true">
              {[
                { v: goals[i], label: String(goals[i]), filled: true },
                { v: xg[i], label: dec(xg[i], 1), filled: false },
              ].map((bar) => (
                <div key={String(bar.filled)} className="flex h-full w-[38%] max-w-7 flex-col items-center justify-end gap-0.5">
                  <span className="text-[11px] leading-none font-semibold tabular-nums" style={{ color: bar.filled ? text : "var(--color-slate)" }}>{bar.label}</span>
                  <div className="w-full rounded-t-[4px]"
                    style={{ height: `${(88 * bar.v) / top}%`, ...(bar.filled ? { background: ink } : { border: `1.5px solid ${ink}`, background: `color-mix(in srgb, ${ink} 10%, white)` }) }} />
                </div>
              ))}
            </div>
            <span className="text-[12px] text-slate">{l}</span>
          </div>
        ))}
      </div>
    </figure>
  );
}

// ─── the slot network (block 1.6) ──────────────────────────────────────────

/** The pairs of slots, in the order of `LabNetwork.pairs`: [1,2], [1,3] … [10,11]. */
const SLOT_PAIRS = Array.from({ length: 11 }, (_, i) => Array.from({ length: 10 - i }, (_, k) => [i, i + 1 + k] as const)).flat();
/** An edge needs this many passes per match to be drawn: about 20 of the 55. */
const MIN_EDGE = 4;
/** `gold.formation_slot_positions.position`, as the site writes it on a node. */
const SLOT_LABEL: Record<string, string> = {
  GK: "POR", RB: "LD", CB: "DFC", LB: "LI", DM: "MCD", CM: "MC", AM: "MP", RW: "ED", LW: "EI", ST: "DC",
};

interface NetSummary {
  formation: string;
  used: number;
  total: number;
  nodes: { role: string; x: number; y: number; sx: number; sy: number; touches: number }[];
  edges: { i: number; j: number; passes: number }[];
  /** Changes to the starting XI against the previous league match, per match; null for an opening day alone. */
  changes: number | null;
  /** Mean over the ten outfield slots of the match-to-match spread of the mean position, metres. */
  spread: number;
}

/**
 * Sums a sample's per-match slot networks. Only matches in the sample's most
 * used formation count: slot 7 of a 4-3-3 is not slot 7 of a 4-2-3-1, so
 * mixing systems would average different roles into one node.
 */
function netSummary(ms: LabMatch[], formations: Lab["formations"]): NetSummary | null {
  if (ms.length === 0) return null;
  const count = new Map<string, number>();
  ms.forEach((m) => count.set(m.net.formation, (count.get(m.net.formation) ?? 0) + 1));
  const formation = [...count].sort((p, q) => q[1] - p[1])[0][0];
  const used = ms.filter((m) => m.net.formation === formation);
  const fm = formations[formation];
  const known = ms.flatMap((m) => (m.net.changes === null ? [] : [m.net.changes]));
  const n = used.length;
  const mean = (g: (m: LabMatch) => number) => used.reduce((s, m) => s + g(m), 0) / n;
  const sd = (g: (m: LabMatch) => number) => {
    if (n < 2) return 0;
    const mu = mean(g);
    return Math.sqrt(used.reduce((s, m) => s + (g(m) - mu) ** 2, 0) / (n - 1));
  };
  const nodes = fm.slots.map((position, k) => ({
    role: SLOT_LABEL[position] ?? position,
    x: mean((m) => m.net.x[k]),
    y: mean((m) => m.net.y[k]),
    sx: sd((m) => m.net.x[k]),
    sy: sd((m) => m.net.y[k]),
    touches: mean((m) => m.net.touches[k]),
  }));
  const outfield = nodes.slice(1);
  return {
    formation: fm.label,
    used: n,
    total: ms.length,
    nodes,
    edges: SLOT_PAIRS.map(([i, j], e) => ({ i, j, passes: mean((m) => m.net.pairs[e]) })).filter((e) => e.passes >= MIN_EDGE),
    changes: known.length ? known.reduce((s, c) => s + c, 0) / known.length : null,
    spread: outfield.reduce((s, p) => s + Math.hypot(p.sx, p.sy), 0) / outfield.length,
  };
}

function SlotPitch({ net, color, title }: { net: NetSummary; color: string; title: string }) {
  const maxT = Math.max(...net.nodes.map((p) => p.touches), 1);
  const maxP = Math.max(...net.edges.map((e) => e.passes), 1);
  const at = (p: { x: number; y: number }) => project("horizontal", p.x, p.y);
  return (
    <Pitch
      title={`${title}: ${net.nodes.map((p) => `${p.role} en x ${dec(p.x, 0)} m, y ${dec(p.y, 0)} m`).join("; ")}`}
      lineColor="var(--color-ink)"
      lineOpacity={0.35}
      underlay={
        <g>
          {net.nodes.map((p, k) => {
            const c = at(p);
            return p.sx > 0 ? (
              <ellipse key={k} cx={c.x} cy={c.y} rx={2 * p.sx} ry={2 * p.sy} fill={color} fillOpacity="0.1" stroke={color} strokeOpacity="0.45" strokeWidth="0.25" strokeDasharray="0.8 0.6" />
            ) : null;
          })}
        </g>
      }
    >
      {net.edges.map((e, k) => {
        const p = at(net.nodes[e.i]);
        const q = at(net.nodes[e.j]);
        return <line key={k} x1={p.x} y1={p.y} x2={q.x} y2={q.y} stroke={color} strokeOpacity="0.4" strokeWidth={0.25 + (1.5 * e.passes) / maxP} strokeLinecap="round" />;
      })}
      {net.nodes.map((p, k) => {
        const c = at(p);
        const r = 1.5 + (1.2 * p.touches) / maxT;
        return (
          <g key={k}>
            <circle cx={c.x} cy={c.y} r={r} fill={color} stroke="#fff" strokeWidth="0.4" />
            <text x={c.x} y={c.y + 0.7} textAnchor="middle" fontSize="1.9" fontWeight="700" fill="#fff">{p.role}</text>
          </g>
        );
      })}
    </Pitch>
  );
}

/**
 * Block 1.6: the sample's pass network by formation slot, never by player
 * (DATA_LAB: a network over 19 matches stays 11 nodes). Nodes at the mean
 * position of the slot's touches, sized by touches; edges by completed passes
 * per match (receiver inferred); a dashed ellipse of two standard deviations (one hid behind the node)
 * shows how much that mean position moved from match to match. Under it, the
 * two stability figures: XI rotation and positional spread. Comparison: a
 * toggle between the two samples, the figures for both.
 */
export function SlotNetwork({ formations, a, b }: { formations: Lab["formations"]; a: LabMatch[]; b?: LabMatch[] }) {
  const [which, setWhich] = useState<"A" | "B">("A");
  const na = netSummary(a, formations);
  const nb = b ? netSummary(b, formations) : null;
  const shown = which === "B" && nb ? nb : na;
  if (!shown) return null;
  // One row per figure; a column per sample (short values in a comparison).
  const rows: { k: string; v: (n: NetSummary) => string }[] = [
    { k: "Sistema más usado", v: (n) => `${n.formation} · ${n.used} de ${n.total}${nb ? "" : " partidos"}` },
    { k: "Rotación del once", v: (n) => (n.changes === null ? "—" : nb ? `${dec(n.changes, 1)} (${pct((100 * n.changes) / 11, 0)})` : `${dec(n.changes, 1)} cambios por partido (${pct((100 * n.changes) / 11, 0)} del once)`) },
    { k: "Variación de las posiciones medias", v: (n) => (nb ? `${dec(n.spread, 1)} m` : `${dec(n.spread, 1)} m entre partidos`) },
  ];
  const cols = [na!, ...(nb ? [nb] : [])];
  return (
    <figure className="flex flex-col gap-3">
      {nb && (
        <div className="flex gap-1 self-start rounded-pill bg-panel-deep p-1">
          {(["A", "B"] as const).map((k) => (
            <button key={k} type="button" aria-pressed={which === k} onClick={() => setWhich(k)}
              className={`rounded-pill px-3 py-1 text-[13px] font-semibold ${which === k ? "bg-team text-white" : "text-team hover:bg-chalk"}`}>
              Muestra {k}
            </button>
          ))}
        </div>
      )}
      <SlotPitch net={shown} color={which === "B" && nb ? B_COLOR : A_COLOR} title={`Red de pases por puesto, ${shown.formation}`} />
      <table className="w-full text-[13px]">
        {nb && (
          <thead>
            <tr className="text-[12px]">
              <th />
              <th className="pb-1 text-right font-semibold" style={{ color: A_COLOR }}>A</th>
              <th className="pb-1 text-right font-semibold" style={{ color: B_COLOR }}>B</th>
            </tr>
          </thead>
        )}
        <tbody>
          {rows.map((r) => (
            <tr key={r.k} className="border-t border-chalk">
              <th scope="row" className="py-1.5 pr-3 text-left font-normal text-slate">{r.k}</th>
              {cols.map((n, s) => (
                <td key={s} className="py-1.5 pl-3 text-right font-medium sm:whitespace-nowrap" style={{ color: nb ? (s === 0 ? A_COLOR : B_COLOR) : "var(--color-ink)" }}>{r.v(n)}</td>
              ))}
            </tr>
          ))}
        </tbody>
      </table>
      <figcaption className="text-[12px] text-slate">
        Cada círculo es un puesto de la alineación, no un jugador: está en la posición media de sus toques y crece con ellos. Solo cuentan los once titulares. Las líneas, pases completados por partido entre dos puestos, a partir de {MIN_EDGE} (el receptor se deduce: Opta no lo registra). La elipse discontinua es la zona donde cayó esa posición media en la mayoría de partidos (dos desviaciones típicas): cuanto mayor, menos fijo es el puesto. Solo cuentan los partidos con el sistema más usado. El ataque va hacia la derecha.
      </figcaption>
    </figure>
  );
}
