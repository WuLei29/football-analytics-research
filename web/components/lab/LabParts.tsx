"use client";

/**
 * LabParts — the drawing primitives of the laboratory demo (md/DATA_LAB.md).
 *
 * Renders: block panels, metric names with their definition on hover or
 * focus, figure cards, percentile / dumbbell rows (with the verdict key),
 * stacked bars, the lane pitch (one third, its five lanes, a bar per lane),
 * the 30-zone heat pitch (single, pair, difference), scatters (club crests
 * in the team analysis, A/B dots in a comparison), the season path, the
 * thirds pitch (build-up reach), the defensive-line pitch, phase bars,
 * histograms, match state strips, the corner box and 15-minute bands.
 * Props: each takes the sample sums already formed (`Totals`) or plain
 *        numbers; the mode (league or comparison) comes from `LabContext`.
 * Data:  `lib/lab/demo.ts` (invented) through `lib/lab/metrics.ts`.
 *
 * Deviations, deliberate for a layout demo: copy is in `lib/lab/metrics.ts`
 * and inline here rather than `lib/labels.ts`; the charts are static images
 * (no roving tab stop or readout yet) — the interaction model of MatchMap is
 * added when a block is built for real. Sample B is drawn in slate, not
 * rival (DATA_LAB decision Q8), because B is often the same club.
 *
 * Review of 13 Nov 2026 (the author): definitions open on hover and on
 * keyboard focus, not on click; shares of the pitch (thirds, lanes) are drawn
 * on a pitch instead of as plain bars; the season path is cumulative points
 * against xP and the league's pace, and in a comparison the two samples'
 * running averages on one axis. SVG text is used for the data labels on the
 * small pitches (as the zone numbers already were): the pitch is the axis.
 */

import { createContext, useContext, useEffect, useId, useRef, useState, type ReactNode } from "react";

import { dec, num, pct, signed } from "@/lib/format";
import { crestHref, FORMATIONS, seasonLabel, type LabMatch, type Totals, MATCH_LENGTH } from "@/lib/lab/demo";
import { AVAIL_COPY, METRIC, rank, type Avail, type LabMetric, type Unit } from "@/lib/lab/metrics";
import { heatOpacity } from "@/lib/viz/scale";
import { project, projectRect, zoneRect, ZONE_IDS, ZONE_Y_BOUNDARIES } from "@/lib/viz/pitch";
import { Pitch } from "@/components/viz/Pitch";

// ─── context ────────────────────────────────────────────────────────────────

export interface LabCtx {
  compare: boolean;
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
export const B_COLOR = "var(--color-slate)";

// ─── formatting and verdicts ────────────────────────────────────────────────

export function fmt(unit: Unit, v: number | null): string {
  if (v === null || !Number.isFinite(v)) return "—";
  switch (unit) {
    case "dec1": return dec(v, 1);
    case "dec2": return dec(v, 2);
    case "sdec2": return signed(v, 2);
    case "pct": return pct(v, 1);
    case "sec": return `${dec(v, 1)} s`;
    case "m": return `${dec(v, 1)} m`;
    case "ms": return `${dec(v, 2)} m/s`;
    case "int": return num(v);
  }
}

function fmtDelta(unit: Unit, d: number): string {
  const places = unit === "dec2" || unit === "sdec2" || unit === "ms" ? 2 : 1;
  const tail = unit === "pct" ? " pp" : unit === "sec" ? " s" : unit === "m" ? " m" : "";
  return `${signed(d, places)}${tail}`;
}

/**
 * Verdict by league position, in thirds of the table: 1.º–6.º good,
 * 7.º–14.º middling, 15.º–20.º bad (the same cut as the rank chip).
 */
function tierColor(r: number): string {
  if (r <= 6) return "var(--color-good)";
  if (r <= 14) return "var(--color-fair-fill)";
  return "var(--color-bad)";
}

function tierText(r: number): string {
  return r > 6 && r <= 14 ? "var(--color-fair)" : tierColor(r);
}

/** Colour of a difference A − B: good / bad by the metric's direction. */
function deltaColor(m: LabMetric, d: number): string {
  if (m.better === null || Math.abs(d) < 1e-9) return "var(--color-slate)";
  const better = m.better === "up" ? d > 0 : d < 0;
  return better ? "var(--color-good)" : "var(--color-bad)";
}

const mix = (token: string, p: number) => `color-mix(in srgb, var(--color-${token}) ${p}%, transparent)`;

// ─── block shell ────────────────────────────────────────────────────────────

export function Block({ id, title, dek, children, className = "", spot = false }: { id: string; title: string; dek?: string; children: ReactNode; className?: string; spot?: boolean }) {
  return (
    <section className={`${spot ? "bg-spot" : "bg-panel"} rounded-panel p-5 sm:p-7 ${className}`} aria-labelledby={`blk-${id}`}>
      <header className="mb-4 flex flex-wrap items-baseline gap-x-3 gap-y-1">
        <h3 id={`blk-${id}`} className="text-[18px] font-semibold text-ink">{title}</h3>
        <span className="rounded-pill bg-panel-deep px-2 py-0.5 text-[12px] text-slate" title="Bloque del documento DATA_LAB.md">
          {id}
        </span>
        {dek && <p className={`w-full text-[14px] ${spot ? "text-spot-text" : "text-slate"}`}>{dek}</p>}
      </header>
      {children}
    </section>
  );
}

export function AvailPill({ avail }: { avail: Avail }) {
  const style =
    avail === "G"
      ? { background: "var(--color-spot)", color: "var(--color-team)" }
      : avail === "E"
        ? { background: "var(--color-panel-deep)", color: "var(--color-ink)" }
        : { background: mix("fair-fill", 28), color: "var(--color-fair)" };
  return (
    <span className="rounded-pill px-2 py-0.5 text-[12px] font-semibold whitespace-nowrap" style={style} title={AVAIL_COPY[avail].long}>
      {AVAIL_COPY[avail].short}
    </span>
  );
}

/**
 * The metric's name; its definition shows on hover and on keyboard focus.
 * Escape hides it again (WCAG 1.4.13). `display: none` when closed, so a
 * tooltip near the edge never widens the page.
 */
export function MetricName({ m, className = "" }: { m: LabMetric; className?: string }) {
  const id = useId();
  return (
    <span className={`group/def relative inline-block ${className}`}>
      <span
        tabIndex={0}
        aria-describedby={id}
        onKeyDown={(e) => { if (e.key === "Escape") e.currentTarget.blur(); }}
        className="cursor-help rounded-sm underline decoration-chalk decoration-dotted underline-offset-4 outline-none group-hover/def:decoration-team focus-visible:ring-2 focus-visible:ring-team"
      >
        {m.label}
      </span>
      <span
        role="tooltip"
        id={id}
        className="pointer-events-none absolute top-full left-0 z-40 mt-2 hidden w-[min(300px,calc(100vw-48px))] flex-col items-start gap-1.5 rounded-row bg-white px-3.5 py-3 text-left text-[13px] leading-snug font-normal text-slate shadow-float ring-1 ring-ink/[0.07] group-hover/def:flex group-focus-within/def:flex"
      >
        <AvailPill avail={m.avail} />
        <span>{m.def}</span>
        {m.better === null && <span className="text-[12px] font-medium text-ink">Rasgo de estilo: ni mejor ni peor, la barra solo dice dónde está.</span>}
      </span>
    </span>
  );
}

// ─── figure cards ───────────────────────────────────────────────────────────

function RankChip({ m, v }: { m: LabMetric; v: number | null }) {
  const r = rank(m, v);
  if (r === null) return null;
  const top = m.better !== null && r <= 6;
  const bottom = m.better !== null && r >= 15;
  const style = top
    ? { background: mix("good", 12), color: "var(--color-good)" }
    : bottom
      ? { background: mix("bad", 10), color: "var(--color-bad)" }
      : { background: "var(--color-panel)", color: "var(--color-slate)" };
  return (
    <span className="rounded-pill px-2.5 py-0.5 text-[12px] font-semibold" style={style}>
      {r}.º de 20
    </span>
  );
}

export function Figures({ keys }: { keys: string[] }) {
  const { compare, A, B, smallA } = useLab();
  return (
    <div className="grid grid-cols-2 gap-3 md:grid-cols-3 xl:grid-cols-5">
      {keys.map((k) => {
        const m = METRIC[k];
        const a = m.get(A);
        const b = B ? m.get(B) : null;
        return (
          <div key={k} className="flex flex-col gap-2 rounded-panel bg-white p-4 shadow-[var(--shadow-raised)]">
            {!compare && !smallA && <RankChip m={m} v={a} />}
            <MetricName m={m} className="text-[14px] font-medium text-ink" />
            {!compare ? (
              <span className="text-[30px] leading-none font-light text-ink">{fmt(m.unit, a)}</span>
            ) : (
              <div className="flex flex-col gap-1">
                <span className="flex items-baseline gap-2">
                  <SampleDot which="A" />
                  <span className="text-[26px] leading-none font-light" style={{ color: A_COLOR }}>{fmt(m.unit, a)}</span>
                </span>
                <span className="flex items-baseline gap-2">
                  <SampleDot which="B" />
                  <span className="text-[20px] leading-none font-light text-slate">{fmt(m.unit, b)}</span>
                </span>
                {a !== null && b !== null && (
                  <span className="text-[14px] font-semibold" style={{ color: deltaColor(m, a - b) }}>
                    {fmtDelta(m.unit, a - b)}
                  </span>
                )}
              </div>
            )}
          </div>
        );
      })}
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

// ─── rows: league position (league) or dumbbell (comparison) ─────────────────────

export function Rows({ keys, columns = 1, legend = false }: { keys: string[]; columns?: 1 | 2 | 3; legend?: boolean }) {
  const { compare } = useLab();
  return (
    <>
      <dl className={`grid gap-x-8 gap-y-4 ${columns === 2 ? "md:grid-cols-2" : columns === 3 ? "md:grid-cols-3" : ""}`}>
        {keys.map((k) => (compare ? <DumbbellRow key={k} m={METRIC[k]} /> : <PercentileLine key={k} m={METRIC[k]} />))}
      </dl>
      {legend && (compare ? <CompareKey /> : <VerdictKey />)}
    </>
  );
}

function Swatch({ color }: { color: string }) {
  return <span className="inline-block h-2 w-4 rounded-pill align-middle" style={{ background: color }} />;
}

/** What the bar colours of a league-position row mean. */
export function VerdictKey() {
  return (
    <div className="mt-5 flex flex-col gap-1.5 border-t border-chalk pt-3 text-[12px] text-slate">
      <span>La cifra de la derecha es su puesto entre los 20 clubes (1.º = el mejor); la barra, lo lejos que llega (llena = 1.º). El color dice si es bueno:</span>
      <span className="flex flex-wrap gap-x-4 gap-y-1">
        <span className="flex items-center gap-1.5"><Swatch color="var(--color-good)" /> del 1.º al 6.º</span>
        <span className="flex items-center gap-1.5"><Swatch color="var(--color-fair-fill)" /> del 7.º al 14.º</span>
        <span className="flex items-center gap-1.5"><Swatch color="var(--color-bad)" /> del 15.º al 20.º</span>
        <span className="flex items-center gap-1.5"><Swatch color={A_COLOR} /> rasgo de estilo: sin veredicto; 1.º = el que más (más posesión no es mejor ni peor)</span>
      </span>
    </div>
  );
}

function CompareKey() {
  return (
    <p className="mt-5 border-t border-chalk pt-3 text-[12px] text-slate">
      Cada fila: A y B sobre el rango de la liga (la raya es su media). La diferencia va en verde si A mejora, en rojo si empeora y en gris si es un rasgo de estilo.
    </p>
  );
}

function PercentileLine({ m }: { m: LabMetric }) {
  const { A, smallA } = useLab();
  const v = m.get(A);
  // Review of 16 Nov 2026: the reader gets the league position, not a
  // percentile ("17.º en posesión" reads at once); the bar keeps the
  // percentile's job as a length, scaled so 1.º fills it and 20.º is a stub.
  const r = smallA ? null : rank(m, v);
  const p = r === null ? null : Math.round((100 * (21 - r)) / 20);
  return (
    <div>
      <div className="flex items-baseline justify-between gap-3 text-[14px]">
        <dt className="text-slate"><MetricName m={m} /></dt>
        <dd className="shrink-0 font-medium text-ink">{fmt(m.unit, v)}</dd>
      </div>
      <div className="mt-1.5 flex items-center gap-3">
        <svg viewBox="0 0 100 6" preserveAspectRatio="none" className="h-1.5 flex-1" aria-hidden="true">
          <line x1="3" y1="3" x2="97" y2="3" stroke="var(--color-chalk)" strokeWidth="6" strokeLinecap="round" vectorEffect="non-scaling-stroke" />
          {p !== null && p > 0 && (
            <line x1="3" y1="3" x2={3 + (94 * p) / 100} y2="3" stroke={m.better === null ? A_COLOR : tierColor(r!)} strokeWidth="6" strokeLinecap="round" vectorEffect="non-scaling-stroke" />
          )}
        </svg>
        <span className="w-[4ch] text-right text-[13px] font-medium" style={{ color: r === null || m.better === null ? "var(--color-slate)" : tierText(r) }}
          aria-label={r === null ? undefined : `${r}.º de 20`}>
          {r === null ? "—" : `${r}.º`}
        </span>
      </div>
    </div>
  );
}

/** A and B as two dots on the league's range (mean ± 2.5 sd), mean ticked. */
function DumbbellRow({ m }: { m: LabMetric }) {
  const { A, B } = useLab();
  const a = m.get(A);
  const b = B ? m.get(B) : null;
  const [mean, sd] = m.league;
  const lo = mean - 2.5 * sd;
  const hi = mean + 2.5 * sd;
  const xs = (v: number) => 4 + (92 * (Math.min(hi, Math.max(lo, v)) - lo)) / (hi - lo);
  return (
    <div>
      <div className="flex items-baseline justify-between gap-3 text-[14px]">
        <dt className="text-slate"><MetricName m={m} /></dt>
        <dd className="flex shrink-0 items-baseline gap-2">
          <span className="font-medium" style={{ color: A_COLOR }}>{fmt(m.unit, a)}</span>
          <span className="text-slate">{fmt(m.unit, b)}</span>
          {a !== null && b !== null && (
            <span className="text-[13px] font-semibold" style={{ color: deltaColor(m, a - b) }}>{fmtDelta(m.unit, a - b)}</span>
          )}
        </dd>
      </div>
      <svg viewBox="0 0 100 10" preserveAspectRatio="none" className="mt-1.5 h-2.5 w-full" aria-hidden="true">
        <line x1="4" y1="5" x2="96" y2="5" stroke="var(--color-chalk)" strokeWidth="6" strokeLinecap="round" vectorEffect="non-scaling-stroke" />
        <line x1={xs(mean)} y1="1" x2={xs(mean)} y2="9" stroke="var(--color-slate)" strokeWidth="1" vectorEffect="non-scaling-stroke" />
        {a !== null && b !== null && (
          <line x1={xs(a)} y1="5" x2={xs(b)} y2="5" stroke="var(--color-slate)" strokeOpacity="0.5" strokeWidth="2" vectorEffect="non-scaling-stroke" />
        )}
        {b !== null && <circle cx={xs(b)} cy="5" r="3.6" fill={B_COLOR} />}
        {a !== null && <circle cx={xs(a)} cy="5" r="3.6" fill={A_COLOR} />}
      </svg>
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
          <div className="flex items-center gap-2"><SampleDot which="A" /><Bar parts={partsA} color={A_COLOR} /></div>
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
  /** Per lane, % of the crossings that ended in a shot (A, and B in a comparison). */
  inner?: { a: number[]; b?: number[] };
  /** Key line for the inner fill. */
  innerLabel?: string;
  className?: string;
}) {
  const max = Math.max(...a, ...(b ?? []), 1e-9);
  // Labels stack above the taller bar of the lane: A, then B.
  const labelLines = 1 + (b ? 1 : 0);
  // Review of 16 Nov 2026 (2nd): short, slim bars, so the pitch reads first.
  const room = Math.min(9, to - line - 2 - 4.4 * labelLines);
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
    const at = (k: number) => project("vertical", top + 4.4 * k, mid);
    const lines: ReactNode[] = [
      <text key="a" x={at(0).x} y={at(0).y} textAnchor="middle" fontSize="3.6" fontWeight="600" fill={A_COLOR} {...halo}>{b ? `A ${pct(va, 0)}` : pct(va, 0)}</text>,
    ];
    if (vb_ !== undefined) lines.push(<text key="b" x={at(1).x} y={at(1).y} textAnchor="middle" fontSize="3.2" fontWeight="600" fill={B_COLOR} {...halo}>{`B ${pct(vb_, 0)}`}</text>);
    // The inner rates, under the line: A first, then B.
    const below = (k: number) => project("vertical", line - 3.4 - 4 * k, mid);
    if (inner) {
      lines.push(<text key="ia" x={below(0).x} y={below(0).y} textAnchor="middle" fontSize="3.2" fontWeight="600" fill={A_COLOR}>{b ? `A ${pct(inner.a[i], 0)}` : pct(inner.a[i], 0)}</text>);
      if (inner.b) lines.push(<text key="ib" x={below(1).x} y={below(1).y} textAnchor="middle" fontSize="3" fontWeight="600" fill={B_COLOR}>{`B ${pct(inner.b[i], 0)}`}</text>);
    }
    return (
      <g key={i}>
        {vb_ === undefined
          ? rect(va, lo, hi, A_COLOR, inner?.a[i])
          : <>{rect(va, mid + 0.35, hi, A_COLOR, inner?.a[i])}{rect(vb_, lo, mid - 0.35, B_COLOR, inner?.b?.[i])}</>}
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
          <p className="mt-2 text-[12px] text-slate">Puntos porcentuales: azul, la zona pesa más en A; gris, más en B.</p>
        </div>
      )}
    </div>
  );
}

// ─── scatter of the 20 clubs ────────────────────────────────────────────────

/**
 * The 20 clubs on two axes. Team analysis (`crests`): every club as its
 * crest, the Espanyol's on a blue ring. Comparison: the 19 others as chalk
 * dots and the two samples as the A / B balls, joined by a dashed line.
 */
export function Scatter({ title, league, a, b, xLabel, yLabel, xFmt, yFmt, invertY = false, quadrants, crests = false }: {
  title: string;
  league: { x: number; y: number; club: string }[];
  a: { x: number; y: number } | null;
  b?: { x: number; y: number } | null;
  xLabel: string;
  yLabel: string;
  xFmt: (v: number) => string;
  yFmt: (v: number) => string;
  invertY?: boolean;
  quadrants?: [string, string, string, string];
  crests?: boolean;
}) {
  // Review of 16 Nov 2026: the plot fills the height its card is given (next
  // to a taller block in a two-column row). The viewBox stays 100 wide and
  // takes the box's height, so crests and text keep their size; alone, the
  // box keeps its 100:66 ratio.
  const [H, setH] = useState(66);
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
  return (
    <figure className="flex grow flex-col">
      <figcaption className="mb-2 text-[14px] font-medium text-ink">{title}</figcaption>
      <div ref={box} className="relative aspect-[100/66] grow">
      <svg viewBox={`0 0 100 ${H}`} className="absolute inset-0 h-full w-full rounded-row bg-white" role="img" aria-label={title}>
        <line x1={sx(mx)} y1="3" x2={sx(mx)} y2={H - 3} stroke="var(--color-chalk)" strokeWidth="0.3" strokeDasharray="1 1" />
        <line x1="5" y1={sy(my)} x2="95" y2={sy(my)} stroke="var(--color-chalk)" strokeWidth="0.3" strokeDasharray="1 1" />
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
                <title>{`${p.club}: ${xFmt(p.x)} · ${yFmt(p.y)}`}</title>
                <image href={crestHref(p.club)} x={sx(p.x) - C / 2} y={sy(p.y) - C / 2} width={C} height={C} />
              </g>
            ))}
            {a && (
              <g>
                <title>{`Espanyol: ${xFmt(a.x)} · ${yFmt(a.y)}`}</title>
                <circle cx={sx(a.x)} cy={sy(a.y)} r={C * 0.78} fill="#fff" stroke={A_COLOR} strokeWidth="0.6" />
                <image href={crestHref("Espanyol")} x={sx(a.x) - C * 0.6} y={sy(a.y) - C * 0.6} width={C * 1.2} height={C * 1.2} />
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
      <p className="mt-1.5 flex flex-wrap justify-between gap-2 text-[12px] text-slate">
        <span>Eje x: {xLabel}{a ? ` · ${b ? "A " : "Espanyol "}${xFmt(a.x)}` : ""}{b ? ` · B ${xFmt(b.x)}` : ""}</span>
        <span>Eje y: {yLabel}{a ? ` · ${b ? "A " : "Espanyol "}${yFmt(a.y)}` : ""}{b ? ` · B ${yFmt(b.y)}` : ""}</span>
      </p>
      <p className="text-[12px] text-slate">
        {crests
          ? "Los 20 clubes por su escudo (cifras de los otros 19 inventadas); el del Espanyol, sobre el anillo azul. Pasa el ratón por un escudo para ver sus cifras. Líneas discontinuas: media de la liga."
          : "Puntos grises: los otros 19 clubes (inventados). Líneas discontinuas: media de la liga."}
      </p>
    </figure>
  );
}

// ─── the season path ────────────────────────────────────────────────────────

/** League points per match (invented), the pace line of the season path. */
export const LEAGUE_PPM = 1.37;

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
    <div className="relative mr-[4.75rem] ml-10 sm:mr-[6.5rem] h-[240px]">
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
        <span key={dv.at} className="absolute -top-1 ml-1.5 text-[12px] font-medium text-slate" style={{ left: `${dv.at}%` }}>{dv.label}</span>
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
 * Block 0.2, the season path. Team analysis: the points the sample has
 * gathered, match by match, against the points its chances deserved (xP)
 * and the league's average pace, with every result as a cell underneath.
 * Comparison: the two samples' running points per match (and xP per match)
 * on one axis, match 1 of each sample at the left, so samples of different
 * length still compare. The xGD view is the 5-match rolling xGD.
 */
export function SeasonPath({ a, b }: { a: LabMatch[]; b: LabMatch[] }) {
  const { compare } = useLab();
  const [view, setView] = useState<"points" | "xgd">("points");
  const xgd = (ms: LabMatch[]) => ms.map((m) => m.xg - m.xga);

  const dividers = (ms: LabMatch[], centred: boolean) =>
    ms.flatMap((m, i) =>
      i > 0 && m.season !== ms[i - 1].season
        ? [{ at: centred ? (100 * i) / ms.length : (100 * i) / ms.length, label: seasonLabel(m.season) }]
        : [],
    );

  let chart: ReactNode;
  let key: ReactNode;
  if (!compare) {
    const n = a.length;
    if (view === "points") {
      const pts = cumsum(a.map((m) => m.pts));
      const xp = cumsum(a.map((m) => m.xp));
      const pace = pts.map((_, i) => i * LEAGUE_PPM);
      const top = Math.max(...pts, ...xp, ...pace, 3);
      const step = niceStep(top);
      const ticks = Array.from({ length: Math.floor(top / step) + 1 }, (_, i) => i * step);
      chart = (
        <PathChart slots={n + 1} centred={false} y0={0} y1={Math.ceil(top / step) * step} ticks={ticks} tickFmt={(v) => dec(v, 0)}
          dividers={dividers(a, false)} label="Puntos acumulados, xP acumulados y ritmo medio de la liga"
          series={[
            { key: "pace", values: pace, color: "var(--color-slate)", dash: "2 4", width: 1.5, end: `Liga ${dec(pace[n], 0)}` },
            { key: "xp", values: xp, color: A_COLOR, dash: "6 4", width: 2, end: `${dec(xp[n], 1)} xP` },
            { key: "pts", values: pts, color: A_COLOR, end: `${dec(pts[n], 0)} pts` },
          ]} />
      );
      key = (
        <>
          <LineKey color={A_COLOR} label="Puntos sumados" />
          <LineKey color={A_COLOR} dash="6 4" label="Puntos esperados (xP)" />
          <LineKey color="var(--color-slate)" dash="2 4" label={`Ritmo medio de la liga (${dec(LEAGUE_PPM, 2)} por partido)`} />
          <ResultKey />
        </>
      );
    } else {
      const v = xgd(a);
      const r = rolling(v);
      const top = Math.max(0.5, ...v.map(Math.abs));
      const lim = Math.ceil(top * 2) / 2;
      const ticks = lim >= 1 ? [-lim, -lim / 2, 0, lim / 2, lim] : [-lim, 0, lim];
      chart = (
        <PathChart slots={n} centred y0={-lim} y1={lim} ticks={ticks} tickFmt={(x) => signed(x, 1)}
          dividers={dividers(a, true)} label="xGD de cada partido y media móvil de cinco" barWidth={0.42}
          bars={v.map((x) => ({ v: x, color: x >= 0 ? tint("good", 32) : tint("bad", 28) }))}
          series={[{ key: "roll", values: r, color: A_COLOR, width: 1.75, area: 0.1, end: `${signed(r.at(-1) ?? 0, 2)} xGD` }]} />
      );
      key = (
        <>
          <span>Barras: xGD de cada partido (verde a favor, rojo en contra)</span>
          <LineKey color={A_COLOR} label="Media móvil de 5 partidos" />
          <ResultKey />
        </>
      );
    }
    chart = (
      <>
        {chart}
        <div className="mt-3 mr-[4.75rem] ml-10 sm:mr-[6.5rem] flex gap-[2px]" aria-hidden="true">
          {a.map((m) => (
            <span key={m.id} className="h-3 flex-1 rounded-[2px]" style={{ background: RESULT_FILL(m.pts) }}
              title={`J${m.md} ${seasonLabel(m.season)} · ${m.opp} (${m.home ? "C" : "F"}) ${m.gf}–${m.ga}`} />
          ))}
        </div>
        <div className="mt-1 mr-[4.75rem] ml-10 sm:mr-[6.5rem] flex justify-between text-[12px] text-slate">
          <span>J{a[0].md} · {seasonLabel(a[0].season)}</span>
          <span>J{a[n - 1].md} · {seasonLabel(a[n - 1].season)}</span>
        </div>
      </>
    );
  } else {
    const slots = Math.max(a.length, b.length);
    const pad = (xs: (number | null)[]) => [...xs, ...new Array(slots - xs.length).fill(null)];
    if (view === "points") {
      chart = (
        <PathChart slots={slots} centred={false} y0={0} y1={3} ticks={[0, 1, 2, 3]} tickFmt={(v) => dec(v, 0)} dividers={[]}
          label="Puntos por partido acumulados de las dos muestras"
          series={[
            { key: "lg", values: new Array(slots).fill(LEAGUE_PPM), color: "var(--color-slate)", dash: "2 4", width: 1.5, end: `Liga ${dec(LEAGUE_PPM, 2)}` },
            { key: "bxp", values: pad(runningMean(b.map((m) => m.xp))), color: B_COLOR, dash: "6 4", width: 2, end: `B ${dec(runningMean(b.map((m) => m.xp)).at(-1) ?? 0, 2)} xP` },
            { key: "axp", values: pad(runningMean(a.map((m) => m.xp))), color: A_COLOR, dash: "6 4", width: 2, end: `A ${dec(runningMean(a.map((m) => m.xp)).at(-1) ?? 0, 2)} xP` },
            { key: "b", values: pad(runningMean(b.map((m) => m.pts))), color: B_COLOR, end: `B ${dec(runningMean(b.map((m) => m.pts)).at(-1) ?? 0, 2)} pts` },
            { key: "a", values: pad(runningMean(a.map((m) => m.pts))), color: A_COLOR, end: `A ${dec(runningMean(a.map((m) => m.pts)).at(-1) ?? 0, 2)} pts` },
          ]} />
      );
      key = (
        <>
          <LineKey color={A_COLOR} label="A: puntos por partido hasta la fecha" />
          <LineKey color={B_COLOR} label="B: lo mismo" />
          <LineKey color="var(--color-slate)" dash="6 4" label="Discontinua: xP por partido de cada una" />
          <LineKey color="var(--color-slate)" dash="2 4" label="Media de la liga" />
        </>
      );
    } else {
      const ra = rolling(xgd(a));
      const rb = rolling(xgd(b));
      const top = Math.max(0.5, ...[...ra, ...rb].map((v) => Math.abs(v ?? 0)));
      const lim = Math.ceil(top * 4) / 4;
      chart = (
        <PathChart slots={slots} centred={false} y0={-lim} y1={lim} ticks={[-lim, 0, lim]} tickFmt={(x) => signed(x, 2)} dividers={[]}
          label="xGD, media móvil de cinco, de las dos muestras"
          series={[
            { key: "b", values: pad(rb), color: B_COLOR, width: 1.75, end: `B ${signed(rb.at(-1) ?? 0, 2)}` },
            { key: "a", values: pad(ra), color: A_COLOR, width: 1.75, area: 0.1, end: `A ${signed(ra.at(-1) ?? 0, 2)}` },
          ]} />
      );
      key = (
        <>
          <LineKey color={A_COLOR} label="A: xGD, media móvil de 5 partidos" />
          <LineKey color={B_COLOR} label="B: lo mismo" />
        </>
      );
    }
    chart = (
      <>
        {chart}
        <div className="mt-2 mr-[4.75rem] ml-10 sm:mr-[6.5rem] flex justify-between text-[12px] text-slate">
          <span>Partido 1 de cada muestra (las líneas empiezan en el 3.º: antes, un solo resultado lo mueve todo)</span>
          <span>Partido {slots}</span>
        </div>
      </>
    );
  }

  return (
    <div className="flex flex-col gap-3">
      <div className="flex gap-1 self-start rounded-pill bg-spot-deep p-1">
        {(["points", "xgd"] as const).map((k) => (
          <button key={k} type="button" aria-pressed={view === k} onClick={() => setView(k)}
            className={`rounded-pill px-3.5 py-1.5 text-[14px] font-semibold ${view === k ? "bg-team text-white" : "text-team hover:bg-spot"}`}>
            {k === "points" ? (compare ? "Puntos por partido" : "Puntos acumulados") : "xGD"}
          </button>
        ))}
      </div>
      <div className="rounded-row bg-white px-3 pt-6 pb-3 sm:px-5">{chart}</div>
      <div className="flex flex-wrap gap-x-5 gap-y-1 text-[12px] text-spot-text">{key}</div>
    </div>
  );
}

// ─── build-up reach: the thirds pitch ───────────────────────────────────────

/**
 * Block 1.7. A horizontal pitch cut into its thirds; in each third a bar
 * standing on the bottom touchline: of every 100 possessions that start in
 * the own third, how many reach that third; by the goal, how many end in a
 * shot. The pitch is the axis, so the drop-off reads as distance.
 */
export function ThirdsPitch({ a, b }: { a: Totals["buildup"]; b?: Totals["buildup"] }) {
  const steps = [
    { k: "starts", name: "Tercio propio", cx: 17.5 },
    { k: "mid", name: "Tercio medio", cx: 52.5 },
    { k: "final", name: "Último tercio", cx: 79.25 },
    { k: "shot", name: "Tiro", cx: 96.5 },
  ] as const;
  const H = 52;
  const share = (t: Totals["buildup"], k: (typeof steps)[number]["k"]) => (100 * t[k]) / (t.starts || 1);
  const height = (t: Totals["buildup"], k: (typeof steps)[number]["k"]) => Math.max(0.8, (H * share(t, k)) / 100);
  const halo = { stroke: "var(--viz-ground, #fff)", strokeWidth: 1, paintOrder: "stroke" as const };
  /** The bars of one step and their labels, stacked above the taller bar (A nearest). */
  const step = (k: (typeof steps)[number]["k"], cx: number, w: number) => {
    const rect = (t: Totals["buildup"], x0: number, x1: number, color: string) => {
      const r = projectRect("horizontal", x0, 0, x1, height(t, k));
      return <rect x={r.x} y={r.y} width={r.width} height={r.height} rx="0.8" fill={color} />;
    };
    const top = project("horizontal", cx, Math.max(height(a, k), b ? height(b, k) : 0)).y;
    return (
      <g key={k}>
        {b ? <>{rect(a, cx - w / 2, cx - 0.4, A_COLOR)}{rect(b, cx + 0.4, cx + w / 2, B_COLOR)}</> : rect(a, cx - w / 2, cx + w / 2, A_COLOR)}
        <text x={cx} y={top - 1.4} textAnchor="middle" fontSize={b ? 3.2 : 3.9} fontWeight="600" fill={A_COLOR} {...halo}>{b ? `A ${pct(share(a, k), 0)}` : pct(share(a, k), 0)}</text>
        {b && <text x={cx} y={top - 5.2} textAnchor="middle" fontSize="2.9" fontWeight="600" fill={B_COLOR} {...halo}>{`B ${pct(share(b, k), 0)}`}</text>}
      </g>
    );
  };
  const third = (x0: number, x1: number) => projectRect("horizontal", x0, 0, x1, 68);
  const mid = third(35, 70);
  return (
    <figure className="flex w-full max-w-[560px] flex-col gap-2">
      <Pitch
        title={`Salida desde el tercio propio: ${steps.map((s) => `${s.name} ${pct(share(a, s.k), 0)}`).join(", ")}`}
        lineColor="var(--color-ink)"
        lineOpacity={0.3}
        underlay={
          <g>
            <rect x={mid.x} y={mid.y} width={mid.width} height={mid.height} fill="var(--color-ink)" fillOpacity="0.03" />
            {[35, 70].map((x) => {
              const p0 = project("horizontal", x, 0);
              const p1 = project("horizontal", x, 68);
              return <line key={x} x1={p0.x} y1={p0.y} x2={p1.x} y2={p1.y} stroke="var(--color-ink)" strokeOpacity="0.35" strokeWidth="0.35" strokeDasharray="1.4 1" />;
            })}
          </g>
        }
      >
        {steps.map((s) => (
          <text key={s.k} x={s.cx} y="4.6" textAnchor="middle" fontSize="2.7" fill="var(--color-slate)">{s.name}</text>
        ))}
        {steps.map((s) => step(s.k, s.cx, s.k === "shot" ? 7 : 11))}
      </Pitch>
      <p className="text-[12px] text-slate">
        De cada 100 posesiones que empiezan en su tercio, cuántas llegan a cada tercio y, junto a la portería, cuántas acaban en tiro. El ataque va hacia la derecha.
        {b ? " Azul, muestra A; gris, muestra B." : ""}
      </p>
    </figure>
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

export function PhaseTable({ labels, a, b }: {
  labels: string[];
  a: { shots: number[]; xg: number[]; n: number };
  b?: { shots: number[]; xg: number[]; n: number } | null;
}) {
  const maxXg = Math.max(...a.xg.map((v) => v / a.n), ...(b ? b.xg.map((v) => v / b.n) : []), 1e-9);
  return (
    <table className="w-full text-[13px]">
      <thead>
        <tr className="text-left text-slate">
          <th className="pb-2 font-medium">Tipo de ataque</th>
          <th className="pb-2 text-right font-medium">Tiros / partido</th>
          <th className="w-[40%] pb-2 pl-3 font-medium">xG / partido</th>
          <th className="pb-2 text-right font-medium">xG / tiro</th>
        </tr>
      </thead>
      <tbody>
        {labels.map((l, i) => {
          const rowA = { s: a.shots[i] / a.n, x: a.xg[i] / a.n, q: a.shots[i] ? a.xg[i] / a.shots[i] : null };
          const rowB = b ? { s: b.shots[i] / b.n, x: b.xg[i] / b.n, q: b.shots[i] ? b.xg[i] / b.shots[i] : null } : null;
          return (
            <tr key={l} className="border-t border-white/0 align-middle">
              <td className="py-1.5 text-ink">{l}</td>
              <td className="py-1.5 text-right">
                <span style={{ color: A_COLOR }}>{dec(rowA.s, 1)}</span>
                {rowB && <span className="ml-2 text-slate">{dec(rowB.s, 1)}</span>}
              </td>
              <td className="py-1.5 pl-3">
                <div className="flex flex-col gap-1">
                  <div className="flex items-center gap-2"><div className="h-2 rounded-pill" style={{ width: `${(85 * rowA.x) / maxXg}%`, background: A_COLOR }} /><span>{dec(rowA.x, 2)}</span></div>
                  {rowB && <div className="flex items-center gap-2"><div className="h-2 rounded-pill" style={{ width: `${(85 * rowB.x) / maxXg}%`, background: B_COLOR }} /><span className="text-slate">{dec(rowB.x, 2)}</span></div>}
                </div>
              </td>
              <td className="py-1.5 text-right">
                <span style={{ color: A_COLOR }}>{rowA.q === null ? "—" : dec(rowA.q, 2)}</span>
                {rowB && <span className="ml-2 text-slate">{rowB.q === null ? "—" : dec(rowB.q, 2)}</span>}
              </td>
            </tr>
          );
        })}
      </tbody>
    </table>
  );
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
              {sb && <span className="ml-1 text-slate">{pct(sb[i], 0)}</span>}
            </span>
            <span className="text-center text-[12px] text-slate">{l}</span>
          </div>
        ))}
      </div>
    </figure>
  );
}

// ─── match state strips ─────────────────────────────────────────────────────

const STATE_FILL = { w: "var(--color-good)", d: "var(--color-fair-fill)", l: "var(--color-bad)" } as const;

export function StateStrips({ matches }: { matches: LabMatch[] }) {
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
        segs.push({ from: prev, to: MATCH_LENGTH, s: g > 0 ? "w" : g < 0 ? "l" : "d" });
        return (
          <div key={m.id} className="grid grid-cols-[8.5rem_1fr_3rem] items-center gap-3 text-[12px]">
            <span className="truncate text-slate">J{m.md} · {m.opp} {m.home ? "(C)" : "(F)"}</span>
            <svg viewBox={`0 0 ${MATCH_LENGTH} 4`} preserveAspectRatio="none" className="h-3 w-full" aria-label={`Jornada ${m.md}, ${m.gf}-${m.ga}`}>
              {segs.map((s, i) => <rect key={i} x={s.from} y="0" width={Math.max(0, s.to - s.from)} height="4" fill={STATE_FILL[s.s]} fillOpacity="0.75" />)}
              {m.goals.map((goal, i) => <rect key={`g${i}`} x={goal.m - 0.35} y="0" width="0.7" height="4" fill={goal.f ? A_COLOR : "var(--color-ink)"} />)}
            </svg>
            <span className="text-right text-ink">{m.gf}–{m.ga}</span>
          </div>
        );
      })}
      <p className="mt-2 text-[12px] text-slate">Verde: ganando · ámbar: empatando · rojo: perdiendo. Rayas: goles (azul a favor, negro en contra). Cada fila enlazará a su partido.</p>
    </div>
  );
}

// ─── corners: the box ───────────────────────────────────────────────────────

/** The attacking box seen from the halfway line, delivery targets as cells. */
export function CornerBox({ title, counts, shots, xg, color }: { title: string; counts: number[]; shots: number[]; xg: number[]; color: string }) {
  const total = counts.reduce((a, b) => a + b, 0) || 1;
  const max = Math.max(...counts.map((c) => c / total), 1e-9);
  // x across the pitch width (0-68), y depth from the goal line (0-30).
  const cells = [
    { x: 13.84, y: 0, w: 11, h: 10 }, // near post
    { x: 24.84, y: 0, w: 18.32, h: 12 }, // centre
    { x: 43.16, y: 0, w: 11, h: 10 }, // far post
    { x: 20, y: 16.5, w: 28, h: 9 }, // edge
    { x: 0, y: 0, w: 13.84, h: 14 }, // short
  ];
  const labels = ["Primer palo", "Centro", "Segundo palo", "Frontal", "En corto"];
  return (
    <figure>
      <figcaption className="mb-2 text-[14px] font-medium text-ink">{title}</figcaption>
      <svg viewBox="-2 -3 72 32" className="w-full rounded-row bg-white" role="img" aria-label={title}>
        {cells.map((c, i) => (
          <rect key={i} x={c.x} y={c.y} width={c.w} height={c.h} fill={color} fillOpacity={0.08 + (0.7 * counts[i]) / total / max} rx="0.6" />
        ))}
        <g fill="none" stroke="var(--color-ink)" strokeOpacity="0.5" strokeWidth="0.3">
          <line x1="0" y1="0" x2="68" y2="0" />
          <rect x="13.84" y="0" width="40.32" height="16.5" />
          <rect x="24.84" y="0" width="18.32" height="5.5" />
          <rect x="30.34" y="-2" width="7.32" height="2" />
        </g>
        {cells.map((c, i) => (
          <text key={`t${i}`} x={c.x + c.w / 2} y={c.y + c.h / 2 + 0.5} textAnchor="middle" fontSize="2.2" fill="var(--color-ink)">
            <tspan x={c.x + c.w / 2}>{labels[i]} {pct((100 * counts[i]) / total, 0)}</tspan>
            <tspan x={c.x + c.w / 2} dy="2.8" fill="var(--color-slate)">{num(shots[i])} tiros · {dec(xg[i], 2)} xG</tspan>
          </text>
        ))}
        <circle cx="0" cy="0" r="0.8" fill="var(--color-ink)" />
      </svg>
      <p className="mt-1 text-[12px] text-slate">Córner lanzado desde la esquina superior izquierda (en la versión real: separado por lado y, si el calificador es fiable, cerrado o abierto).</p>
    </figure>
  );
}

// ─── goals by 15-minute band ────────────────────────────────────────────────

export function Bands({ title, gf, ga, xf, xa }: { title: string; gf: number[]; ga: number[]; xf: number[]; xa: number[] }) {
  const max = Math.max(...gf, ...ga, ...xf, ...xa, 1);
  const labels = ["0–15", "15–30", "30–45", "45–60", "60–75", "75–90+"];
  return (
    <figure>
      <figcaption className="mb-2 text-[14px] font-medium text-ink">{title}</figcaption>
      <div className="flex h-36 items-end gap-2 rounded-row bg-white px-3 pt-3 pb-2">
        {labels.map((l, i) => (
          <div key={l} className="flex h-full flex-1 flex-col items-center justify-end gap-1">
            <div className="flex w-full flex-1 items-end justify-center gap-[3px]">
              <div className="w-1/5 rounded-t-[4px]" style={{ height: `${(100 * gf[i]) / max}%`, background: A_COLOR }} title={`Goles a favor ${gf[i]}`} />
              <div className="w-1/5 rounded-t-[4px] border border-team" style={{ height: `${(100 * xf[i]) / max}%` }} title={`xG a favor ${dec(xf[i], 1)}`} />
              <div className="w-1/5 rounded-t-[4px]" style={{ height: `${(100 * ga[i]) / max}%`, background: "var(--color-rival)" }} title={`Goles en contra ${ga[i]}`} />
              <div className="w-1/5 rounded-t-[4px] border border-rival" style={{ height: `${(100 * xa[i]) / max}%` }} title={`xG en contra ${dec(xa[i], 1)}`} />
            </div>
            <span className="text-[12px] text-slate">{l}</span>
          </div>
        ))}
      </div>
      <p className="mt-1 text-[12px] text-slate">Lleno: goles · contorno: xG. Azul a favor, rojo en contra (el rival, como en el resto del sitio).</p>
    </figure>
  );
}

// ─── the slot network (block 1.6) ──────────────────────────────────────────

interface NetSummary {
  formation: string;
  used: number;
  total: number;
  nodes: { role: string; x: number; y: number; sx: number; sy: number; touches: number }[];
  edges: { i: number; j: number; passes: number }[];
  /** Changes to the starting XI against the previous league match, per match. */
  changes: number;
  /** Mean over the ten outfield slots of the match-to-match spread of the mean position, metres. */
  spread: number;
}

/**
 * Sums a sample's per-match slot networks. Only matches in the sample's most
 * used formation count: slot 7 of a 4-3-3 is not slot 7 of a 4-2-3-1, so
 * mixing systems would average different roles into one node.
 */
function netSummary(ms: LabMatch[]): NetSummary | null {
  if (ms.length === 0) return null;
  const count = new Map<string, number>();
  ms.forEach((m) => count.set(m.net.formation, (count.get(m.net.formation) ?? 0) + 1));
  const formation = [...count].sort((p, q) => q[1] - p[1])[0][0];
  const used = ms.filter((m) => m.net.formation === formation);
  const fm = FORMATIONS[formation];
  const n = used.length;
  const mean = (g: (m: LabMatch) => number) => used.reduce((s, m) => s + g(m), 0) / n;
  const sd = (g: (m: LabMatch) => number) => {
    if (n < 2) return 0;
    const mu = mean(g);
    return Math.sqrt(used.reduce((s, m) => s + (g(m) - mu) ** 2, 0) / (n - 1));
  };
  const nodes = fm.slots.map((role, k) => ({
    role,
    x: mean((m) => m.net.x[k]),
    y: mean((m) => m.net.y[k]),
    sx: sd((m) => m.net.x[k]),
    sy: sd((m) => m.net.y[k]),
    touches: mean((m) => m.net.touches[k]),
  }));
  const outfield = nodes.slice(1);
  return {
    formation,
    used: n,
    total: ms.length,
    nodes,
    edges: fm.edges.map(([i, j], e) => ({ i, j, passes: mean((m) => m.net.pairs[e]) })),
    changes: ms.reduce((s, m) => s + m.net.changes, 0) / ms.length,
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
export function SlotNetwork({ a, b }: { a: LabMatch[]; b?: LabMatch[] }) {
  const [which, setWhich] = useState<"A" | "B">("A");
  const na = netSummary(a);
  const nb = b ? netSummary(b) : null;
  const shown = which === "B" && nb ? nb : na;
  if (!shown) return null;
  // One row per figure; a column per sample (short values in a comparison).
  const rows: { k: string; v: (n: NetSummary) => string }[] = [
    { k: "Sistema más usado", v: (n) => `${n.formation} · ${n.used} de ${n.total}${nb ? "" : " partidos"}` },
    { k: "Rotación del once", v: (n) => (nb ? `${dec(n.changes, 1)} (${pct((100 * n.changes) / 11, 0)})` : `${dec(n.changes, 1)} cambios por partido (${pct((100 * n.changes) / 11, 0)} del once)`) },
    { k: "Variación de las posiciones medias", v: (n) => (nb ? `${dec(n.spread, 1)} m` : `${dec(n.spread, 1)} m de un partido a otro`) },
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
                <td key={s} className="py-1.5 pl-3 text-right font-medium whitespace-nowrap" style={{ color: nb ? (s === 0 ? A_COLOR : B_COLOR) : "var(--color-ink)" }}>{r.v(n)}</td>
              ))}
            </tr>
          ))}
        </tbody>
      </table>
      <figcaption className="text-[12px] text-slate">
        Cada círculo es un puesto de la alineación, no un jugador: está en la posición media de sus toques y crece con ellos. Las líneas, pases completados por partido entre dos puestos (el receptor se deduce: Opta no lo registra). La elipse discontinua es la zona donde cayó esa posición media en la mayoría de partidos (dos desviaciones típicas): cuanto mayor, menos fijo es el puesto. Solo cuentan los partidos con el sistema más usado. El ataque va hacia la derecha.
      </figcaption>
    </figure>
  );
}
