"use client";

/**
 * ValueBlocks — the lab's six VAEP blocks (22 and 28 Dec 2026).
 *
 * Renders: 0.7 where a team's value comes from, by kind of action, for and
 * against; 0.8 the same by tipo de jugada, per play; 1.10's row, the value made in the final third; 1.16 where on the pitch it plays against where it creates value,
 * in total and per action;
 * 2.7 what its defending is worth; 3.5 what each loss costs, split into the
 * chance given up and the danger opened; 4.4 who delivers set pieces better
 * than the league. In a comparison every block puts A beside B. 0.7, 0.8 and
 * 2.7 are the same list (`ValueRows`): a bar, the figure and its zone per side.
 * Props: none; the samples come from `ValueContext`.
 * Data:  `teams/{team}/vaep.json` (WEB_DATA §10b) through `lib/lab/vaep.ts`.
 *
 * Not here on purpose: VAEP by scoreline (the score is an input of the model,
 * so the cut would partly read itself back) and VAEP of shots as a verdict
 * (xG is the right measure). Fouls and deflections are left out of 0.7 because
 * their value is an artefact of how Opta logs them (WEB_DATA §10b).
 *
 * Deviation, as in the rest of the lab demo: copy inline (DATA_LAB §8). The
 * zone maps are static images whose totals are in the accessible name.
 */

import Link from "next/link";
import { createContext, useContext, useState, type ReactNode } from "react";

import { Pitch } from "@/components/viz/Pitch";
import { dec, num, signed } from "@/lib/format";
import { sequenceKind } from "@/lib/labels";
import { DEFEND_GROUPS, DEFEND_TOTAL, PLAY_ROWS, VALUE_GROUPS, type PlayRow, type ValueSample } from "@/lib/lab/vaep";
import { type Reading } from "@/lib/lab/zones";
import { routes } from "@/lib/routes";
import { ZONE_IDS, zoneRect } from "@/lib/viz/pitch";
import { heatOpacity } from "@/lib/viz/scale";

import { A_COLOR, B_COLOR, Block, SampleDot, useLab } from "./LabParts";
import { StatTable } from "./StatTable";
import { DetailContext, ZoneMeter, ZoneText } from "./Zones";

export const ValueContext = createContext<{ compare: boolean; A: ValueSample | null; B: ValueSample | null } | null>(null);

function useValue() {
  const c = useContext(ValueContext);
  if (!c) throw new Error("ValueBlocks used outside ValueContext");
  return c;
}

// ─── shared pieces ──────────────────────────────────────────────────────────

/** A block with its link to the method; hands its body two non-empty samples. */
function ValueBlock({ id, title, dek, detail = false, lead, children }: {
  id: string; title: string; dek?: string; detail?: boolean;
  /** Said before anything else, with the sample's own figures. */
  lead?: (A: ValueSample, B: ValueSample | null) => ReactNode;
  children: (A: ValueSample, B: ValueSample | null) => ReactNode;
}) {
  const { compare, A, B } = useValue();
  return (
    <Block id={id} title={title} dek={dek} detail={detail}>
      {!A || (compare && !B) ? (
        <p className="text-[14px] text-slate">La muestra no tiene ningún partido con esos filtros.</p>
      ) : (
        <div className="flex flex-col gap-5">
          {lead?.(A, B)}
          <p className="text-[13px]">
            <Link href={`${routes.methodology()}#vaep`} className="font-semibold text-team hover:underline">Qué es el VAEP</Link>
          </p>
          {children(A, B)}
        </div>
      )}
    </Block>
  );
}

function Pills<T extends string>({ label, value, options, onChange }: {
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

interface Side {
  value: string;
  r: Reading | null;
  noisy?: boolean;
  /** Under the name: how often, or what the figure is made of. */
  note?: string;
}

interface ValueRow {
  key: string;
  name: ReactNode;
  sides: Side[];
  strong?: boolean;
  sub?: boolean;
}

/**
 * A row per kind of action or play; per side, its bar, its figure and its
 * zone. One line on a desktop; under `lg`, or `stacked`, the sides go one
 * under the other, each with its caption and the bar below.
 */
function ValueRows({ label, heads, rows, format, which, stacked = false }: {
  label: string;
  /** Over each side on a desktop, beside it on a phone; none when there is only one. */
  heads: { long: ReactNode; short: ReactNode }[];
  rows: ValueRow[];
  format: (v: number) => string;
  /** The sample of each side, for a missing zone's wording. */
  which: readonly ("A" | "B")[];
  stacked?: boolean;
}) {
  const detail = useContext(DetailContext);
  // With the clubs open, the label reads beside the name, not after the strip.
  const beside = detail && which.length === 1;
  const wide = stacked ? "" : which.length > 1 ? "lg:grid-cols-[minmax(0,1.2fr)_minmax(0,2fr)_minmax(0,2fr)] lg:gap-x-8" : "lg:grid-cols-[minmax(0,1fr)_minmax(0,2fr)] lg:gap-x-8";
  return (
    <div className="rounded-row bg-white p-4 sm:p-5">
      {heads.length > 0 && !stacked && (
        <div aria-hidden="true" className={`hidden pb-2 text-[13px] font-medium text-slate lg:grid ${wide}`}>
          <span />
          {heads.map((h, i) => <span key={i}>{h.long}</span>)}
        </div>
      )}
      <ul aria-label={label}>
        {rows.map((row, k) => (
          <li key={row.key} className={`grid items-center gap-y-2 py-2.5 text-[14px] border-chalk ${k ? "border-t" : heads.length && !stacked ? "lg:border-t" : ""} ${wide}`}>
            <span className={`min-w-0 text-ink ${row.strong ? "font-semibold" : "font-medium"} ${row.sub ? "pl-4" : ""}`}>
              {row.name}
              {beside && <> <ZoneText r={row.sides[0].r} noisy={row.sides[0].noisy} which={which[0]} className="ml-1.5" /></>}
              {which.length === 1 && row.sides[0].note && <span className="block text-[13px] font-normal text-slate">{row.sides[0].note}</span>}
            </span>
            {row.sides.map((s, i) => (
              <span key={i} className={`grid min-w-0 grid-cols-[minmax(0,1fr)_auto_auto] items-center gap-x-3 gap-y-1.5 ${stacked ? "" : "lg:grid-cols-[minmax(0,1fr)_auto_7.8rem]"}`}>
                <span className={`text-[13px] text-slate ${stacked ? "" : detail ? "lg:invisible" : "lg:hidden"}`}>{heads[i]?.short}</span>
                <span className={`order-last col-span-3 ${stacked || detail ? "" : "lg:order-none lg:col-span-1"}`}><ZoneMeter r={s.r} format={format} which={which[i]} /></span>
                <span className="text-right font-medium text-ink">{s.value}</span>
                {!beside && <ZoneText r={s.r} noisy={s.noisy} which={which[i]} className="justify-self-start" />}
                {which.length > 1 && s.note && <span className="order-last col-span-3 text-[13px] text-slate">{s.note}</span>}
              </span>
            ))}
          </li>
        ))}
      </ul>
    </div>
  );
}

const sampleHead = (which: "A" | "B") => ({
  long: <span className="flex items-center gap-2"><SampleDot which={which} /> Muestra {which}</span>,
  short: <SampleDot which={which} />,
});
const goals = (v: number) => signed(v, 2);

// ─── 0.7: where the value comes from ────────────────────────────────────────

export function ValueByAction() {
  const [side, setSide] = useState<"f" | "a">("f");
  return (
    <ValueBlock id="0.7" title="Cómo genera valor el equipo" detail
      dek="Cada acción con balón, en la misma unidad: cuánto acerca un gol a favor y cuánto aleja uno en contra. VAEP por partido, según el tipo de acción.">
      {(A, B) => {
        const cells = VALUE_GROUPS.map((g) => {
          const read = (s: ValueSample, which: "f" | "a") => {
            const noisy = g.noisy?.includes(which) ?? false;
            return { ...s.side(which, { key: `0.7 ${g.key} ${which === "f" ? "for" : "against"}`, families: g.families, noisy }), noisy };
          };
          return { key: g.key, label: g.label, sides: B ? [read(A, side), read(B, side)] : [read(A, "f"), read(A, "a")] };
        });
        const less = <span className="font-semibold text-ink">cuanto menos, mejor</span>;
        return (
          <>
            {B ? (
              <div className="flex flex-wrap items-center gap-x-4 gap-y-2">
                <Pills label="A favor o en contra" value={side} onChange={setSide} options={[["f", "A favor"], ["a", "En contra"]]} />
                {side === "a" && <p className="text-[13px] text-slate">Lo que hace el rival: {less}</p>}
              </div>
            ) : (
              <>
                <Highlights cells={cells} />
                <p className="text-[13px] text-slate lg:hidden">En contra, lo que hace el rival: {less}</p>
              </>
            )}
            <ValueRows label="VAEP por partido según el tipo de acción" format={goals} which={B ? ["A", "B"] : ["A", "A"]}
              heads={B ? [sampleHead("A"), sampleHead("B")] : [{ long: "El Espanyol", short: "A favor" }, { long: <>El rival, contra el Espanyol: {less}</>, short: "En contra" }]}
              rows={cells.map((c) => ({ key: c.key, name: c.label, sides: c.sides.map((x) => ({ value: goals(x.value), r: x.reading, noisy: x.noisy })) }))} />
            <p className="max-w-[110ch] text-[12px] text-slate">
              El VAEP se lee en la escala de los goles: 1 es pasar de no tener opciones a marcar seguro. No están las faltas ni los rebotes: Opta apunta las faltas a los dos equipos y su valor no se puede repartir bien. En los tiros, el xG es mejor medida.
            </p>
          </>
        );
      }}
    </ValueBlock>
  );
}

/** Goals a match from the league's mean that make a sentence. */
const NOTABLE = 0.05;

/**
 * What a reader would take away: what gives, and what costs, the most goals
 * against the league's mean. Only outside "Media tabla": inside, it is not news.
 */
function Highlights({ cells }: { cells: { key: string; label: string; sides: { reading: Reading | null }[] }[] }) {
  const all = cells
    // Shots are xG's.
    .filter((c) => c.key !== "shot")
    .flatMap((c) => c.sides.map(({ reading: r }, i) => ({ key: c.key, text: c.label, who: i ? "del rival" : "del Espanyol", r })))
    .flatMap((x) => (x.r ? [{ ...x, r: x.r, gain: (x.r.better === "down" ? -1 : 1) * (x.r.value - x.r.mean) }] : []));
  if (all.length === 0) return null;
  const notable = all.filter((x) => x.r.band !== 0 && Math.abs(x.gain) >= NOTABLE).sort((x, y) => y.gain - x.gain);
  // "Best at failed touches" is not a sentence.
  const best = notable.find((x) => x.gain > 0 && x.key !== "touch");
  const last = notable.at(-1);
  const worst = last && last.gain < 0 ? last : undefined;
  return (
    <dl className="grid gap-3 sm:grid-cols-2">
      {([["Lo mejor", best], ["Lo peor", worst]] as const).map(([title, x]) => (
        <div key={title} className="rounded-row bg-white px-4 py-3">
          <dt className="text-[13px] text-slate">{title}</dt>
          <dd className="text-[16px] font-semibold text-ink">
            {x ? <>{x.text} <span className="font-normal text-slate">{x.who}</span></> : <span className="font-normal text-slate">Nada destaca</span>}
          </dd>
          {x && (
            <dd className="mt-0.5 text-[13px] text-slate">
              <ZoneText r={x.r} className="mr-1" /> {dec(Math.abs(x.gain), 2)} goles por partido {x.gain > 0 ? "mejor" : "peor"} que la media
            </dd>
          )}
        </div>
      ))}
    </dl>
  );
}

// ─── 0.8: by tipo de jugada ─────────────────────────────────────────────────

const PLAY_LABELS: Record<string, string> = { set_piece: "Balón parado al área" };

export function ValueByPlayType() {
  const [open, setOpen] = useState(false);
  return (
    <ValueBlock id="0.8" title="Qué jugadas aprovecha mejor" detail
      dek="Cuánto más, o menos, saca de cada tipo de jugada que un equipo medio de La Liga con ese mismo tipo.">
      {(A, B) => {
        const samples = B ? [A, B] : [A];
        const row = (play: PlayRow, sub = false): ValueRow => ({
          key: play.key,
          sub,
          name: play.key === "set_piece" ? (
            <button type="button" aria-expanded={open} onClick={() => setOpen(!open)} className="rounded-pill text-left font-semibold text-team hover:underline">
              {PLAY_LABELS[play.key]} <span aria-hidden="true">{open ? "−" : "+"}</span>
            </button>
          ) : PLAY_LABELS[play.key] ?? sequenceKind(play.key),
          sides: samples.map((s) => {
            const { count, value, over } = s.plays(play);
            return {
              value: over ? goals(over.value) : "—", r: over, noisy: !play.steady,
              note: `${dec(count, 1)} por partido${value === null ? "" : ` · VAEP ${signed(value, 1)} cada 100`}`,
            };
          }),
        });
        return (
          <>
            <ValueRows label="VAEP por cada 100 jugadas, frente a la media de La Liga, según el tipo de jugada" format={goals}
              which={B ? ["A", "B"] : ["A"]} heads={B ? [sampleHead("A"), sampleHead("B")] : []}
              rows={PLAY_ROWS.flatMap((g) => [
                row(g),
                ...(g.key === "set_piece" && open ? g.types.map((t) => row({ key: t, types: [t], steady: false }, true)) : []),
              ])} />
            <p className="max-w-[110ch] text-[12px] text-slate">
              La cifra es el VAEP de cada 100 jugadas de ese tipo, sin contar los tiros, menos lo que saca de ellas la media de La Liga. En balón parado, la media es la de sus mismos córners, faltas y saques de banda.
              No están los penaltis ni las faltas directas, que son solo un tiro, ni las jugadas que no llegan arriba.
            </p>
          </>
        );
      }}
    </ValueBlock>
  );
}

// ─── the signed zone map ────────────────────────────────────────────────────

/** Thirty signed figures: team ink where value is made, red where it is lost. */
function ValuePitch({ values, max, title, places, color = A_COLOR, plain = false }: {
  values: number[]; max: number; title: string; places: 0 | 1 | 2; color?: string;
  /** Counts and costs: one ink, no sign. */
  plain?: boolean;
}) {
  const floor = 0.5 * 10 ** -places;
  return (
    <Pitch title={title} lineColor="var(--color-ink)" lineOpacity={0.5} cased
      underlay={
        <g>
          {ZONE_IDS.map((id, i) => {
            const r = zoneRect("horizontal", id);
            return <rect key={id} x={r.x} y={r.y} width={r.width} height={r.height}
              fill={values[i] < 0 ? "var(--color-bad)" : color} fillOpacity={heatOpacity(Math.abs(values[i]), max)} />;
          })}
        </g>
      }>
      {ZONE_IDS.map((id, i) => {
        const r = zoneRect("horizontal", id);
        const v = values[i];
        if (Math.abs(v) < floor) return null;
        return (
          <text key={id} x={r.x + r.width / 2} y={r.y + r.height / 2 + 1.2} textAnchor="middle" fontSize="3.2"
            fill={heatOpacity(Math.abs(v), max) > 0.5 ? "#fff" : "var(--color-ink)"}>
            {plain ? dec(v, places) : signed(v, places)}
          </text>
        );
      })}
    </Pitch>
  );
}

/** One map, or A and B on one scale. */
function PitchPair({ a, b, title, places, plain, thirds: thirdsOf, className = "max-w-[900px]" }: {
  a: number[]; b: number[] | null; title: string; places: 0 | 1 | 2; plain?: boolean; className?: string;
  /** The three thirds of a map of rates, which do not add up: [A, B]. */
  thirds?: [number[], number[] | null];
}) {
  // A cost map has no "negative cost" to show: a hair under zero is zero.
  if (plain) {
    a = a.map((v) => Math.max(0, v));
    b = b && b.map((v) => Math.max(0, v));
  }
  const max = Math.max(...a.map(Math.abs), ...(b ?? []).map(Math.abs));
  const label = (v: number[], which = "") => {
    const thirds = thirdsOf?.[v === a ? 0 : 1] ?? [0, 1, 2].map((t) => v.slice(t * 10, t * 10 + 10).reduce((s, x) => s + x, 0));
    return `${title}${which}. Tercio propio ${dec(thirds[0], places)}, tercio medio ${dec(thirds[1], places)}, último tercio ${dec(thirds[2], places)}.`;
  };
  if (!b) return <div className={`mx-auto w-full ${className}`}><ValuePitch values={a} max={max} title={label(a)} places={places} plain={plain} /></div>;
  return (
    <div className="grid gap-4 md:grid-cols-2">
      {([["A", a, A_COLOR], ["B", b, B_COLOR]] as const).map(([which, v, color]) => (
        <div key={which}>
          <p className="mb-1 flex items-center gap-2 text-[13px] text-slate"><SampleDot which={which} /> Muestra {which}</p>
          <ValuePitch values={v} max={max} title={label(v, `, muestra ${which}`)} places={places} color={color} plain={plain} />
        </div>
      ))}
    </div>
  );
}

const per10 = (s: ValueSample, values: number[]) => values.map((v) => (10 * v) / s.matches);
/** Actions a zone needs before its value per action is shown. */
const ZONE_FLOOR = 50;
const ZONE_NOTE = "El ataque va hacia la derecha; la banda derecha queda abajo.";

// ─── 1.16: quantity against value ───────────────────────────────────────────

export function ValueZones() {
  const [mode, setMode] = useState<"v" | "q" | "n">("v");
  const share = (v: number[]) => {
    const total = v.reduce((s, x) => s + x, 0) || 1;
    return v.map((x) => (100 * x) / total);
  };
  /** VAEP per 100 actions; a zone with few of them stays blank. */
  const quality = (s: ValueSample) => s.zones.play_v.map((v, i) => (s.zones.play_n[i] >= ZONE_FLOOR ? (100 * v) / s.zones.play_n[i] : 0));
  const qualityThirds = (s: ValueSample) => [0, 1, 2].map((t) => {
    const sum = (x: number[]) => x.slice(t * 10, t * 10 + 10).reduce((acc, v) => acc + v, 0);
    return (100 * sum(s.zones.play_v)) / (sum(s.zones.play_n) || 1);
  });
  return (
    <ValueBlock id="1.16" title="Dónde juega y dónde genera valor"
      dek="Sus pases, centros, conducciones y regates, según la zona en la que empiezan: cuántos hace en cada una, cuánto valor suman y cuánto vale cada uno. Donde más juega no siempre es donde más daño hace.">
      {(A, B) => {
        const get = (s: ValueSample) => (mode === "n" ? share(s.zones.play_n) : mode === "q" ? quality(s) : per10(s, s.zones.play_v));
        return (
          <>
            <Pills label="Qué muestra el mapa" value={mode} onChange={setMode} options={[["n", "Dónde juega"], ["v", "Dónde genera valor"], ["q", "Valor por acción"]]} />
            <PitchPair a={get(A)} b={B && get(B)} places={mode === "n" ? 0 : 1} plain={mode === "n"}
              thirds={mode === "q" ? [qualityThirds(A), B && qualityThirds(B)] : undefined}
              title={mode === "n" ? "Porcentaje de las acciones por zona" : mode === "q" ? "VAEP por zona cada 100 acciones" : "VAEP por zona cada 10 partidos"} />
            <p className="text-[12px] text-slate">
              {mode === "n" ? "Cada número: de cada 100 acciones del equipo, cuántas empiezan en esa zona. Dice dónde juega, no si lo hace bien." : mode === "q" ? `Cada número: VAEP de cada 100 acciones que empiezan en esa zona. El valor total mezcla cuánto juega ahí con lo bien que lo hace; este mide solo lo segundo. En blanco, las zonas con menos de ${ZONE_FLOOR} acciones o con valor cero.` : "Cada número: VAEP de las acciones que empiezan en esa zona, por cada 10 partidos. En rojo, las zonas donde se pierde más de lo que se gana: sin contar los tiros, no rematar desde el centro del área resta."} {ZONE_NOTE}
            </p>
          </>
        );
      }}
    </ValueBlock>
  );
}

// ─── 1.10: value created in the final third ─────────────────────────────────

/** One more row for 1.10. The box alone is luck (split-half 0.11); the whole third repeats (0.77). */
export function FinalThirdValue() {
  const { A, B } = useValue();
  if (!A) return null;
  const samples = B ? [A, B] : [A];
  return (
    <div className="mt-5">
      <ValueRows label="VAEP generado en el último tercio, por partido" format={goals} which={B ? ["A", "B"] : ["A"]}
        heads={B ? [sampleHead("A"), sampleHead("B")] : []}
        rows={[{
          key: "f3",
          name: <>Valor generado en el último tercio<span className="block text-[13px] font-normal text-slate">VAEP de los pases, centros, conducciones y regates que empiezan ahí, sin contar los tiros. <Link href={`${routes.methodology()}#vaep`} className="font-semibold text-team hover:underline">Qué es el VAEP</Link></span></>,
          sides: samples.map((s) => ({ value: goals(s.finalThird.value), r: s.finalThird.reading })),
        }]} />
    </div>
  );
}

// ─── 2.7: what defending is worth ───────────────────────────────────────────

export function ValueOfDefending() {
  return (
    <ValueBlock id="2.7" title="Lo que vale defender" detail
      dek="Ni el xG ni el xT dan valor a una entrada o a un despeje. El VAEP sí: cuánto peligro quita cada acción defensiva y qué deja preparado para atacar.">
      {(A, B) => (
        <div className={`grid items-center gap-6 ${B ? "" : "lg:grid-cols-[1fr_1.3fr]"}`}>
          <div>
            <ValueRows label="VAEP por partido de cada acción defensiva" format={goals} stacked={!B}
              which={B ? ["A", "B"] : ["A"]} heads={B ? [sampleHead("A"), sampleHead("B")] : []}
              rows={[...DEFEND_GROUPS, DEFEND_TOTAL].map((g) => ({
                key: g.key, name: g.label, strong: g.key === "all",
                sides: (B ? [A, B] : [A]).map((s) => {
                  const { value, count, reading } = s.side("f", { ...g, key: `2.7 ${g.key}` });
                  return { value: goals(value), r: reading, noisy: g.noisy, note: `${dec(count, 1)} por partido` };
                }),
              }))} />
            <p className="mt-3 text-[12px] text-slate">
              La cifra es el VAEP por partido. Solo cuenta lo que se hace con el balón. Cerrar un pase o marcar sin tocarlo no queda en los datos.
            </p>
          </div>
          <div>
            <PitchPair a={per10(A, A.zones.defend_v)} b={B && per10(B, B.zones.defend_v)} places={1}
              title="VAEP de las acciones defensivas por zona cada 10 partidos" />
            <p className="mt-2 text-[12px] text-slate">VAEP de las acciones defensivas en cada zona, por cada 10 partidos. {ZONE_NOTE}</p>
          </div>
        </div>
      )}
    </ValueBlock>
  );
}

// ─── 3.5: what a loss costs ─────────────────────────────────────────────────

const LOSS_VIEWS = [["all", "Coste total"], ["chance", "Ocasión perdida"], ["risk", "Peligro abierto"]] as const;

/** "Pierde 105 balones por partido. Cada 100 le cuestan 0.82 goles: …" */
function LossSentence({ s, which }: { s: ValueSample; which: "A" | "B" | null }) {
  const per100 = (x: number) => dec((100 * x) / (s.loss.count || 1), 2);
  const strong = (x: string) => <strong className="font-semibold">{x}</strong>;
  return (
    <p className="flex items-baseline gap-2 text-[17px] leading-relaxed text-ink">
      {which && <span className="shrink-0"><SampleDot which={which} /></span>}
      <span>
        Pierde {strong(dec(s.loss.count, 0))} balones por partido. Cada 100 le cuestan {strong(`${dec(s.loss.rate.value, 2)} goles`)}: {strong(per100(s.loss.chance.value))} por la ocasión que se corta y {strong(per100(s.loss.risk.value))} por el peligro que abre.
      </span>
    </p>
  );
}

/** A cost with its bar and its zone, once per sample. */
function LossFigures({ get, shown, large = false }: {
  get: (s: ValueSample) => ValueSample["loss"]["rate"];
  shown: readonly (readonly ["A" | "B" | "", ValueSample])[];
  large?: boolean;
}) {
  return shown.map(([w, s]) => (
    <span key={w} className="flex flex-col gap-2">
      <span className="flex flex-wrap items-center gap-x-2.5 gap-y-1">
        {w && <SampleDot which={w} />}
        <span className={`${large ? "text-[44px]" : "text-[26px]"} leading-none font-light text-ink`}>{dec(get(s).value, 2)}</span>
        <ZoneText r={get(s).reading} which={w || "A"} />
      </span>
      <ZoneMeter r={get(s).reading} which={w || "A"} format={(v) => dec(v, 2)} />
    </span>
  ));
}

export function ValueOfLosses() {
  const [view, setView] = useState<(typeof LOSS_VIEWS)[number][0]>("all");
  const { league } = useLab();
  /** The two clubs that pay the most: never the two worst teams, which is why the cost has no verdict. */
  const top = (s: ValueSample) => [...(s.loss.rate.reading?.clubs ?? [])].sort((x, y) => y.v - x.v).slice(0, 2)
    .map((c) => league.clubs.find((x) => x.abbr === c.abbr)?.name ?? c.abbr);
  return (
    <ValueBlock id="3.5" title="Lo que cuesta cada pérdida" detail
      lead={(A, B) => (
        <div className="flex flex-col gap-2 rounded-row bg-white px-5 py-4">
          <LossSentence s={A} which={B ? "A" : null} />
          {B && <LossSentence s={B} which="B" />}
        </div>
      )}>
      {(A, B) => {
        const zones = (s: ValueSample) => per10(s, s.zones.loss_chance.map((c, i) =>
          (view === "risk" ? 0 : c) + (view === "chance" ? 0 : s.zones.loss_risk[i])));
        const shown = B ? [["A", A], ["B", B]] as const : [["", A]] as const;
        const most = top(A);
        const card = "flex flex-col gap-3 rounded-row bg-white p-4 sm:p-5";
        const text = "text-[13px] text-slate";
        return (
          <>
            <div className="grid gap-3 lg:grid-cols-[minmax(0,1fr)_minmax(0,2fr)]">
              <div className={card}>
                <h4 className="text-[15px] font-semibold text-ink">Coste de cada 100 pérdidas</h4>
                <LossFigures get={(s) => s.loss.rate} shown={shown} large />
                <p className={text}>
                  Depende mucho de dónde la pierde: cerca del área rival, cada pérdida corta más. Por eso pagar poco no es jugar mejor
                  {most.length === 2 ? <>, y quienes más pagan son {most[0]} y {most[1]}.</> : "."}
                </p>
              </div>
              <div className={card}>
                <h4 className="text-[15px] font-semibold text-ink">Lo que suma en cada partido</h4>
                <div className="grid gap-x-6 gap-y-5 sm:grid-cols-3">
                  {([
                    ["Ocasión perdida", "chance", "Lo que estaba creando y se queda a medias."],
                    ["Peligro abierto", "risk", "Lo que le regala al rival para atacar. Aquí sí: cuanto menos, mejor."],
                    ["Coste total", "total", "Las dos cosas juntas. Sube si el equipo llega mucho arriba: no quiere decir que la pierda peor."],
                  ] as const).map(([label, key, what]) => (
                    <div key={key} className="flex flex-col gap-2">
                      <h5 className="text-[14px] font-medium text-ink">{label}</h5>
                      <LossFigures get={(s) => s.loss[key]} shown={shown} />
                      <p className={text}>{what}</p>
                    </div>
                  ))}
                </div>
              </div>
            </div>
            <Pills label="Qué coste muestra el mapa" value={view} onChange={setView} options={LOSS_VIEWS} />
            <PitchPair a={zones(A)} b={B && zones(B)} places={1} plain title={`${LOSS_VIEWS.find(([k]) => k === view)![1]} por zona cada 10 partidos`} />
            <p className="max-w-[110ch] text-[12px] text-slate">
              El mapa: goles que cuestan las pérdidas de cada zona, cada 10 partidos. {ZONE_NOTE} Pérdida: un pase, centro, regate o control fallado en juego abierto; los robos en plena conducción no entran. El coste se mide con el VAEP, en la escala de los goles.
            </p>
          </>
        );
      }}
    </ValueBlock>
  );
}

// ─── 4.4: who delivers ──────────────────────────────────────────────────────

const TAKER_FLOOR = 20;
/** Under this distance from the mean (VAEP per 100 deliveries) there is no verdict. */
const AVERAGE_BAND = 0.25;

const TAKER_COLUMNS = [
  { key: "corner", label: "Córners" }, { key: "short", label: "En corto" }, { key: "fk", label: "Faltas al área", short: "Faltas" },
  { key: "all", label: "Total" }, { key: "over", label: "Sobre la media, cada 100", short: "Sobre la media" },
];

export function Takers() {
  return (
    <ValueBlock id="4.4" title="Quién lanza mejor"
      dek="El valor de cada envío frente a la media de La Liga en ese mismo tipo de lanzamiento. Un buen envío cuenta aunque nadie lo remate.">
      {(A, B) => (
        <>
          <div className={`grid gap-5 ${B ? "lg:grid-cols-2" : ""}`}>
            {(B ? [["A", A], ["B", B]] as const : [["", A]] as const).map(([w, s]) => (
              <div key={w} className="min-w-0 rounded-row bg-white p-4 sm:p-5">
                {w && <p className="mb-2 flex items-center gap-2 text-[14px] font-medium"><SampleDot which={w} /> Muestra {w}</p>}
                <StatTable label={`Quién lanza${w ? `, muestra ${w}` : ""}`} first="Lanzador" align="right" columns={TAKER_COLUMNS}
                  grid="md:grid-cols-[minmax(0,1.5fr)_repeat(4,minmax(0,0.8fr))_minmax(0,1.2fr)]"
                  rows={s.takers.slice(0, 8).map((t) => ({
                    key: String(t.id), name: t.name,
                    lines: [{ key: w, cells: [
                      num(t.n.corner), num(t.n.corner_short), num(t.n.free_kick), num(t.total),
                      t.total < TAKER_FLOOR ? <span key="o" className="text-slate">pocos envíos</span>
                        : Math.abs(t.over) < AVERAGE_BAND ? <span key="o" className="text-slate">en la media</span>
                          : <span key="o" className="font-semibold" style={{ color: t.over >= 0 ? "var(--color-good)" : "var(--color-bad)" }}>{signed(t.over, 2)}</span>,
                    ] }],
                  }))} />
              </div>
            ))}
          </div>
          <p className="text-[12px] text-slate">
            VAEP por encima o por debajo de la media de la liga, por cada 100 envíos. Con menos de {TAKER_FLOOR} envíos no se da la cifra. «Faltas al área»: las que se cuelgan, no las que se sacan en corto.
          </p>
        </>
      )}
    </ValueBlock>
  );
}
