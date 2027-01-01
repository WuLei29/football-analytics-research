"use client";

/**
 * Zones — how far a figure is from the league's mean (DATA_LAB §9.7).
 *
 * Renders: `ZoneText`, the label, always a pill ("Nivel Europa", "Media
 *          tabla", on a style trait "Más que la media", "Muy variable" when
 *          the metric is mostly luck); `ZoneBar`, always under or beside it:
 *          half the track is the league's mean, with a tick, and full is two
 *          deviations better; `ClubStrip`, every club as a dot, only behind a
 *          block's "Ver detalle", with `DetailNote` as its key; `ZoneMeter`,
 *          whichever of the two is open. The pill, the bar and the box that
 *          explains the scale are `viz/ZoneMarks`, shared with Temporada.
 * Props:   a `Reading` (lib/lab/zones.ts), or null; `which`, the sample it
 *          belongs to, for what to say when there is no reading.
 * Data:    none of its own; `LabContext` says whether the clubs are loaded.
 *
 * Green, amber and red say how good; blue, a style trait. The bar and the
 * label read the same distance, so they never disagree. The strip always has
 * the better end on the right.
 */

import { createContext, useContext, type ReactNode } from "react";

import { ZoneBar, ZonePill } from "@/components/viz/ZoneMarks";
import type { Reading } from "@/lib/lab/zones";

import { A_COLOR, B_COLOR, useLab } from "./LabParts";

/** Whether the block's "Ver detalle" is open. */
export const DetailContext = createContext(false);

type Which = "A" | "B";

/** What to print with no reading: too few matches, or the clubs are not here. */
function useMissing(which: Which): string {
  const { refA, refB, smallA, smallB } = useLab();
  if (which === "A" ? smallA : smallB) return "Pocos partidos";
  const status = (which === "A" ? refA : refB)?.status;
  return status === "loading" ? "…" : status === "failed" ? "Sin comparación" : "—";
}

/** `noisy`: the metric has no zone whatever the sample. With no reading, plain text: it is not a label. */
export function ZoneText({ r, which = "A", noisy = false, className = "" }: { r: Reading | null; which?: Which; noisy?: boolean; className?: string }) {
  const missing = useMissing(which);
  if (!r && !noisy) return <span className={`text-[13px] text-slate ${className}`}>{missing}</span>;
  return <ZonePill r={noisy ? null : r} className={className} />;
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

/** The key of the open detail, over it: what each mark is. */
export function DetailNote() {
  const { compare } = useLab();
  const dot = (size: string, color: string) => <span aria-hidden="true" className={`inline-block shrink-0 rounded-full ${size}`} style={{ background: color }} />;
  const item = (mark: ReactNode, text: string) => <span className="flex items-center gap-2">{mark}{text}</span>;
  return (
    <div className="mb-5 flex flex-col gap-1.5 rounded-row bg-white px-4 py-3 text-[13px] text-slate">
      <p className="flex flex-wrap gap-x-5 gap-y-1">
        {item(dot("h-1.5 w-1.5", "var(--color-slate)"), "cada club de La Liga")}
        {compare ? <>{item(dot("h-3 w-3", A_COLOR), "muestra A")}{item(dot("h-3 w-3", B_COLOR), "muestra B")}</> : item(dot("h-3 w-3", A_COLOR), "el Espanyol")}
        {item(<span aria-hidden="true" className="h-3.5 w-6 rounded-[5px] bg-spot-deep" />, "zona de media tabla")}
      </p>
      <p>
        A la derecha, siempre el mejor; en los rasgos de estilo, el que más. Los números son los dos extremos.
        {" "}Con menos partidos, la zona de media tabla{compare ? " de cada muestra" : ""} se hace más ancha.
      </p>
    </div>
  );
}
