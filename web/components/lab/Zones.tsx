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
 *          whichever of the two is open; `ZoneKey`, the box that explains the
 *          scale, before each chapter's reading.
 * Props:   a `Reading` (lib/lab/zones.ts), or null; `which`, the sample it
 *          belongs to, for what to say when there is no reading.
 * Data:    none of its own; `LabContext` says whether the clubs are loaded.
 *
 * Green, amber and red say how good; blue, a style trait. The bar and the
 * label read the same distance, so they never disagree. The strip always has
 * the better end on the right.
 */

import { createContext, useContext, type ReactNode } from "react";

import { SCALING_ARTICLE } from "@/lib/links";
import { barFill, NOISY_LABEL, zoneLabel, type Reading } from "@/lib/lab/zones";

import { A_COLOR, B_COLOR, useLab } from "./LabParts";

/** Whether the block's "Ver detalle" is open. */
export const DetailContext = createContext(false);

type Which = "A" | "B";

const INK = { good: "var(--color-good)", fair: "var(--color-fair)", bad: "var(--color-bad)", trait: "var(--color-team)" };
const FILL = { ...INK, fair: "var(--color-fair-fill)" };
const tone = (r: Reading): keyof typeof INK => (r.better === null ? "trait" : r.band > 0 ? "good" : r.band < 0 ? "bad" : "fair");

/** What to print with no reading: too few matches, or the clubs are not here. */
function useMissing(which: Which): string {
  const { refA, refB, smallA, smallB } = useLab();
  if (which === "A" ? smallA : smallB) return "Pocos partidos";
  const status = (which === "A" ? refA : refB)?.status;
  return status === "loading" ? "…" : status === "failed" ? "Sin comparación" : "—";
}

const CHIP: Record<keyof typeof INK, string> = {
  good: "color-mix(in srgb, var(--color-good) 12%, white)",
  fair: "color-mix(in srgb, var(--color-fair-fill) 16%, white)",
  bad: "color-mix(in srgb, var(--color-bad) 10%, white)",
  trait: "var(--pill-trait, var(--color-spot))", // one step deeper inside a spot block (globals.css)
};

function Pill({ tone: t, children, className = "" }: { tone: keyof typeof INK | null; children: ReactNode; className?: string }) {
  return (
    <span className={`inline-block rounded-pill px-2.5 py-0.5 align-baseline text-[12px] leading-snug whitespace-nowrap ${t ? "font-semibold" : "font-medium"} ${className}`}
      style={t ? { color: INK[t], background: CHIP[t] } : { color: "var(--color-slate)", background: "var(--color-panel-deep)" }}>
      {children}
    </span>
  );
}

/** `noisy`: the metric has no zone whatever the sample. With no reading, plain text: it is not a label. */
export function ZoneText({ r, which = "A", noisy = false, className = "" }: { r: Reading | null; which?: Which; noisy?: boolean; className?: string }) {
  const missing = useMissing(which);
  if (noisy || r?.noisy) return <Pill tone={null} className={className}>{NOISY_LABEL}</Pill>;
  if (!r) return <span className={`text-[13px] text-slate ${className}`}>{missing}</span>;
  return <Pill tone={tone(r)} className={className}>{zoneLabel(r)}</Pill>;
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

const SCALE: [string, keyof typeof INK][] = [
  ["Nivel descenso", "bad"], ["Zona baja", "bad"], ["Media tabla", "fair"], ["Nivel Europa", "good"], ["Nivel Champions", "good"],
];

/** The box that explains the labels; folded after the first chapter, where it has been read. */
export function ZoneKey({ open }: { open: boolean }) {
  return (
    <details open={open} className="group rounded-row border border-chalk px-5 py-4 text-[14px] text-slate sm:px-6">
      <summary className="flex cursor-pointer list-none items-center justify-between gap-4 text-[15px] font-semibold text-ink [&::-webkit-details-marker]:hidden">
        Cómo leer las etiquetas
        <span className="text-[13px] text-team"><span className="group-open:hidden">Ver</span><span className="hidden group-open:inline">Ocultar</span></span>
      </summary>
      <div className="mt-4 grid gap-x-10 gap-y-5 lg:grid-cols-[minmax(0,1.15fr)_minmax(0,1fr)]">
        <div className="flex flex-col gap-3">
          <p>
            Cada etiqueta dice lo lejos que está la cifra de la media de La Liga. <span className="font-semibold text-ink">No es el puesto del equipo.</span> Un puesto engaña: entre el 8.º y el 12.º puede no haber casi diferencia.
          </p>
          <div>
            <p className="flex flex-wrap gap-1.5">{SCALE.map(([label, t]) => <Pill key={label} tone={t}>{label}</Pill>)}</p>
            <p className="mt-1.5 text-[13px]">De peor a mejor. En la barra, la raya es la media y, cuanto más llena, mejor.</p>
          </div>
        </div>
        <ul className="flex flex-col gap-2.5">
          <li><Pill tone="trait">Más que la media</Pill> Rasgo de estilo: ni bueno ni malo.</li>
          <li><Pill tone={null}>{NOISY_LABEL}</Pill> Cambia tanto por azar que no sirve para comparar clubes.</li>
          <li><span className="font-semibold text-ink">En contra, menos es mejor:</span> «Zona baja» en xG en contra es que concede más que la media.</li>
          <li className="text-[13px]">
            Inspirado en <a href={SCALING_ARTICLE} target="_blank" rel="noreferrer" className="font-semibold text-team hover:underline">Marc Lamberts, «Scaling methods in football data»</a>.
          </li>
        </ul>
      </div>
    </details>
  );
}
