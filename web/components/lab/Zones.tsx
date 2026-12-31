"use client";

/**
 * Zones — how far a figure is from the league's mean (DATA_LAB §9.7).
 *
 * Renders: `ZoneText` and `ZoneChip`, the label ("Nivel Europa", "Media
 *          tabla", on a style trait "Más que la media", "Muy variable" when
 *          the metric is mostly luck); `ZoneBar`, always under or beside it:
 *          half the track is the league's mean, with a tick, and full is two
 *          deviations better; `ClubStrip`, every club as a dot, only behind a
 *          block's "Ver detalle"; `ZoneMeter`, whichever of the two is open;
 *          `ZoneKey`, the labels and the warning, once under each chapter's
 *          heading.
 * Props:   a `Reading` (lib/lab/zones.ts), or null; `which`, the sample it
 *          belongs to, for what to say when there is no reading.
 * Data:    none of its own; `LabContext` says whether the clubs are loaded.
 *
 * Green, amber and red say how good; blue, a style trait. The bar and the
 * label read the same distance, so they never disagree. The strip always has
 * the better end on the right.
 */

import { createContext, useContext } from "react";

import { barFill, NOISY_LABEL, zoneLabel, type Reading } from "@/lib/lab/zones";

import { A_COLOR, B_COLOR, useLab } from "./LabParts";

/** Whether the block's "Ver detalle" is open. */
export const DetailContext = createContext(false);

type Which = "A" | "B";

const INK = { good: "var(--color-good)", fair: "var(--color-fair)", bad: "var(--color-bad)", trait: "var(--color-team)" };
const FILL = { ...INK, fair: "var(--color-fair-fill)" };
const tone = (r: Reading): keyof typeof INK => (r.better === null ? "trait" : r.band > 0 ? "good" : r.band < 0 ? "bad" : "fair");

/** The ink of a figure that follows its zone; slate without one. */
export const zoneInk = (r: Reading | null): string => (r && !r.noisy ? INK[tone(r)] : "var(--color-slate)");

/** What to print with no reading: too few matches, or the clubs are not here. */
function useMissing(which: Which): string {
  const { refA, refB, smallA, smallB } = useLab();
  if (which === "A" ? smallA : smallB) return "Pocos partidos";
  const status = (which === "A" ? refA : refB)?.status;
  return status === "loading" ? "…" : status === "failed" ? "Sin comparación" : "—";
}

/** `noisy`: the metric has no zone whatever the sample. */
export function ZoneText({ r, which = "A", noisy = false, className = "" }: { r: Reading | null; which?: Which; noisy?: boolean; className?: string }) {
  const missing = useMissing(which);
  if (noisy || r?.noisy || !r) return <span className={`text-[13px] text-slate ${className}`}>{noisy || r?.noisy ? NOISY_LABEL : missing}</span>;
  return <span className={`text-[13px] font-semibold ${className}`} style={{ color: INK[tone(r)] }}>{zoneLabel(r)}</span>;
}

const CHIP: Record<keyof typeof INK, string> = {
  good: "color-mix(in srgb, var(--color-good) 12%, white)",
  fair: "color-mix(in srgb, var(--color-fair-fill) 24%, white)",
  bad: "color-mix(in srgb, var(--color-bad) 10%, white)",
  trait: "var(--color-spot)",
};

export function ZoneChip({ r, which = "A", noisy = false }: { r: Reading | null; which?: Which; noisy?: boolean }) {
  return (
    <span className="rounded-pill px-2.5 py-0.5 leading-tight" style={{ background: r && !r.noisy ? CHIP[tone(r)] : "var(--color-panel)" }}>
      <ZoneText r={r} which={which} noisy={noisy} className="text-[12px]" />
    </span>
  );
}

export function ZoneBar({ r }: { r: Reading | null }) {
  const known = r && !r.noisy;
  return (
    <span className="relative block h-1.5 w-full rounded-pill bg-chalk" aria-hidden="true">
      {known && <span className="block h-full rounded-pill" style={{ width: `${barFill(r)}%`, background: FILL[tone(r)] }} />}
      {known && <span className="absolute -top-[3px] left-1/2 -ml-px h-3 w-0.5 bg-slate" />}
    </span>
  );
}

/** Every club of the reference as a dot; shaded, where this sample would be "Media tabla". */
export function ClubStrip({ r, format, which = "A" }: { r: Reading | null; format: (v: number) => string; which?: Which }) {
  const { compare, league } = useLab();
  const missing = useMissing(which);
  if (!r) return <span className="text-[12px] text-slate">{missing}</span>;
  const sign = r.better === "down" ? -1 : 1;
  const others = r.clubs.filter((c) => c.abbr !== "ESP");
  const ends = [...others.map((c) => c.v), r.value].map((v) => sign * v);
  const [lo, hi] = [Math.min(...ends), Math.max(...ends)];
  const at = (v: number) => Math.max(0, Math.min(100, (100 * (sign * v - lo)) / (hi - lo || 1)));
  const name = (abbr: string) => league.clubs.find((c) => c.abbr === abbr)?.name ?? abbr;
  const [from, to] = r.middle ? r.middle.map(at).sort((a, b) => a - b) : [0, 0];
  const mine = compare ? `Muestra ${which}` : "Espanyol";
  return (
    <span className={`grid grid-cols-[auto_minmax(0,1fr)_auto] items-center gap-2.5 text-[12px] text-slate ${r.noisy ? "opacity-60" : ""}`}>
      <span aria-hidden="true">{format(sign * lo)}</span>
      <span role="img" className="relative block h-4"
        aria-label={`${mine}: ${format(r.value)}. Los clubes van de ${format(sign * lo)} a ${format(sign * hi)}; la media, ${format(r.mean)}.`}>
        <span className="absolute inset-x-0 top-[7.5px] h-px bg-chalk" />
        {r.middle && <span className="absolute top-0 h-4 rounded-[5px] bg-spot-deep" style={{ left: `${from}%`, width: `${to - from}%` }} />}
        {others.map((c) => (
          <span key={c.abbr} title={`${name(c.abbr)}: ${format(c.v)}`} className="absolute top-[5px] -ml-[3px] h-1.5 w-1.5 rounded-full bg-slate/50" style={{ left: `${at(c.v)}%` }} />
        ))}
        <span title={`${mine}: ${format(r.value)}`} className="absolute top-0.5 -ml-1.5 h-3 w-3 rounded-full ring-2 ring-white"
          style={{ left: `${at(r.value)}%`, background: which === "A" ? A_COLOR : B_COLOR }} />
      </span>
      <span aria-hidden="true">{format(sign * hi)}</span>
    </span>
  );
}

/** The bar or, with the block's detail open, the clubs. */
export function ZoneMeter({ r, format, which = "A" }: { r: Reading | null; format: (v: number) => string; which?: Which }) {
  return useContext(DetailContext) ? <ClubStrip r={r} format={format} which={which} /> : <ZoneBar r={r} />;
}

/** Under a block with its detail open. */
export function DetailNote() {
  const { compare } = useLab();
  return (
    <p className="mt-4 max-w-[110ch] text-[12px] text-slate">
      Cada punto es un club; el grande, {compare ? "la muestra (azul, A; malva, B)" : "el Espanyol"}. A la derecha, siempre el mejor; en los rasgos de estilo, el que más. La franja clara es la media tabla{compare ? " de cada muestra" : ""}: con menos partidos se hace más ancha.
    </p>
  );
}

/** What the labels mean, and what they do not. */
export function ZoneKey() {
  const item = (label: string, color: string) => <span className="font-semibold" style={{ color }}>{label}</span>;
  return (
    <div className="flex flex-col gap-1.5 text-[13px] text-slate">
      <p className="flex flex-wrap gap-x-4 gap-y-0.5">
        {item("Nivel Champions", INK.good)}{item("Nivel Europa", INK.good)}{item("Media tabla", INK.fair)}{item("Zona baja", INK.bad)}{item("Nivel descenso", INK.bad)}
        {item("Más o menos que la media", INK.trait)}
        <span>{NOISY_LABEL}</span>
      </p>
      <p className="max-w-[110ch]">
        Cada etiqueta dice lo lejos que está esa cifra de la media de La Liga. <span className="font-semibold text-ink">No es el puesto del equipo en la clasificación.</span> En la barra, la raya es la media y, cuanto más llena, mejor. En azul, los rasgos de estilo: ni buenos ni malos. «Muy variable»: cambia tanto por azar que no sirve para comparar clubes.
      </p>
    </div>
  );
}
