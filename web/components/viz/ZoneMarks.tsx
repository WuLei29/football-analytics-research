/**
 * ZoneMarks — the label and the bar that say how far a figure is from the
 * league's mean (DATA_LAB §9.7), for the lab and for Temporada.
 *
 * Renders: `ZonePill`, the label ("Nivel Europa", "Media tabla", on a style
 *          trait "Más que la media"; "Muy variable" with no reading or a metric
 *          that is mostly luck); `ZoneBar`, half full at the mean, with a tick,
 *          and full two deviations better; `ZoneKey`, the box that explains them.
 * Props:   a `ZoneReading` (lib/lab/zones.ts), or null; `label` on the pill, for
 *          a player's words ("Élite", lib/player/level.ts) instead of a club's.
 * Data:    none of its own.
 *
 * Green, amber and red say how good; blue, a style trait. Label and bar read
 * the same distance, so they never disagree. Lifted out of `lab/Zones` on 1 Jan
 * 2027, which adds what needs the lab's state.
 */

import type { ReactNode } from "react";

import { SCALING_ARTICLE } from "@/lib/links";
import { barFill, NOISY_LABEL, zoneLabel, type ZoneReading } from "@/lib/lab/zones";

const INK = { good: "var(--color-good)", fair: "var(--color-fair)", bad: "var(--color-bad)", trait: "var(--color-team)" };
const FILL = { ...INK, fair: "var(--color-fair-fill)" };
const tone = (r: ZoneReading): keyof typeof INK => (r.better === null ? "trait" : r.band > 0 ? "good" : r.band < 0 ? "bad" : "fair");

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

/** With no reading, the metric has no zone whatever the sample. */
export function ZonePill({ r, className = "", label }: { r: ZoneReading | null; className?: string; label?: string }) {
  if (!r || r.noisy) return <Pill tone={null} className={className}>{NOISY_LABEL}</Pill>;
  return <Pill tone={tone(r)} className={className}>{label ?? zoneLabel(r)}</Pill>;
}

export function ZoneBar({ r }: { r: ZoneReading | null }) {
  const known = r && !r.noisy;
  return (
    <span className="relative block h-1.5 w-full rounded-pill bg-chalk" aria-hidden="true">
      {known && <span className="block h-full rounded-pill" style={{ width: `${barFill(r)}%`, background: FILL[tone(r)] }} />}
      {known && <span className="absolute -top-[3px] left-1/2 -ml-px h-3 w-0.5 bg-slate" />}
    </span>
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
