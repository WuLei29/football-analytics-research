"use client";

/**
 * ValueBlocks — the lab's six VAEP blocks (22 and 28 Dec 2026).
 *
 * Renders: 0.7 where a team's value comes from, by kind of action, for and
 * against; 0.8 the same by tipo de jugada, per play; 1.16 where on the pitch it plays against where it creates value,
 * in total and per action;
 * 2.7 what its defending is worth; 3.5 what each loss costs, split into the
 * chance given up and the danger opened; 4.4 who delivers set pieces better
 * than the league. In a comparison every block puts A beside B.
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
import { DEFEND_GROUPS, PLAY_ROWS, VALUE_GROUPS, type PlayTypeValue, type Ranked, type ValueSample } from "@/lib/lab/vaep";
import { routes } from "@/lib/routes";
import { ZONE_IDS, zoneRect } from "@/lib/viz/pitch";
import { heatOpacity } from "@/lib/viz/scale";

import { A_COLOR, B_COLOR, Block, SampleDot, useLab } from "./LabParts";

export const ValueContext = createContext<{ compare: boolean; A: ValueSample | null; B: ValueSample | null } | null>(null);

function useValue() {
  const c = useContext(ValueContext);
  if (!c) throw new Error("ValueBlocks used outside ValueContext");
  return c;
}

// ─── shared pieces ──────────────────────────────────────────────────────────

/** A block with its link to the method; hands its body two non-empty samples. */
function ValueBlock({ id, title, dek, children }: {
  id: string; title: string; dek: string;
  children: (A: ValueSample, B: ValueSample | null) => ReactNode;
}) {
  const { compare, A, B } = useValue();
  return (
    <Block id={id} title={title} dek={dek}>
      {!A || (compare && !B) ? (
        <p className="text-[14px] text-slate">La muestra no tiene ningún partido con esos filtros.</p>
      ) : (
        <div className="flex flex-col gap-5">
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

type Placed = Pick<Ranked, "rank" | "of">;

function rankInk({ rank, of }: Placed): string {
  if (rank === null) return "var(--color-slate)";
  return rank <= 0.3 * of ? "var(--color-good)" : rank > 0.7 * of ? "var(--color-bad)" : "var(--color-fair)";
}

function RankText({ r }: { r: Placed }) {
  return (
    <span className="text-[13px] font-semibold whitespace-nowrap" style={{ color: rankInk(r) }}>
      {r.rank === null ? "—" : <>{r.rank}.º <span className="font-normal text-slate">de {r.of}</span></>}
    </span>
  );
}

/** A signed bar from a shared zero, `max` on either side. */
function ValueBar({ value, max, color }: { value: number; max: number; color: string }) {
  const w = (46 * Math.abs(value)) / (max || 1);
  return (
    <svg viewBox="0 0 100 8" preserveAspectRatio="none" className="h-2 w-full" aria-hidden="true">
      <line x1="50" y1="0" x2="50" y2="8" stroke="var(--color-chalk)" strokeWidth="2" vectorEffect="non-scaling-stroke" />
      <rect x={value >= 0 ? 50 : 50 - w} y="1" width={w} height="6" fill={color} />
    </svg>
  );
}

// ─── 0.7: where the value comes from ────────────────────────────────────────

export function ValueByAction() {
  const [side, setSide] = useState<"f" | "a">("f");
  const { refA, refB } = useLab();
  return (
    <ValueBlock id="0.7" title="Cómo genera valor el equipo"
      dek="Cada acción con balón, en la misma unidad: cuánto acerca un gol a favor y cuánto aleja uno en contra. VAEP por partido, según el tipo de acción.">
      {(A, B) => {
        const cells = VALUE_GROUPS.map((g) => {
          const placed = (s: ValueSample, which: "f" | "a"): Ranked =>
            (g.noisy?.includes(which) ? { ...s.side(which, g.families), rank: null } : s.side(which, g.families));
          return { ...g, left: placed(A, B ? side : "f"), right: B ? placed(B, side) : placed(A, "a") };
        });
        const max = Math.max(...cells.flatMap((c) => [Math.abs(c.left.value), Math.abs(c.right.value)]));
        const colors = B
          ? [A_COLOR, B_COLOR]
          : [A_COLOR, "var(--color-rival)"];
        return (
          <>
            {B ? (
              <Pills label="A favor o en contra" value={side} onChange={setSide} options={[["f", "A favor"], ["a", "En contra"]]} />
            ) : (
              <Highlights cells={cells} />
            )}
            <div className="overflow-x-auto rounded-row bg-white p-4 sm:p-5">
              <table className="w-full min-w-[640px] text-[14px]">
                <caption className="sr-only">VAEP por partido según el tipo de acción</caption>
                <thead className="text-[13px] text-slate">
                  <tr>
                    <th scope="col" className="w-[26%] pb-2 text-left font-medium">Acción</th>
                    {[0, 1].map((i) => (
                      <th key={i} scope="col" colSpan={3} className="pb-2 pl-5 text-left font-medium">
                        {B ? <span className="flex items-center gap-2"><SampleDot which={i ? "B" : "A"} /> Muestra {i ? "B" : "A"}</span>
                          : i ? "El rival, contra el Espanyol" : "El Espanyol"}
                      </th>
                    ))}
                  </tr>
                </thead>
                <tbody>
                  {cells.map((c) => (
                    <tr key={c.key} className="border-t border-chalk">
                      <th scope="row" className="py-2.5 text-left font-medium text-ink">{c.label}</th>
                      {[c.left, c.right].map((v, i) => (
                        <Cell key={i} v={v} max={max} color={colors[i]} />
                      ))}
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
            <p className="text-[12px] text-slate">
              El VAEP se lee en la escala de los goles: 1 es pasar de no tener opciones a marcar seguro. {B ? `El puesto, entre los clubes de La Liga en el tramo de cada muestra (A, ${refA.phrase}; B, ${refB?.phrase})` : `A la derecha, el puesto entre los clubes de La Liga, ${refA.phrase}`}: 1.º es el que más crea o, en contra, el que menos concede.
              No están las faltas ni los rebotes: Opta apunta las faltas a los dos equipos y su valor no se puede repartir bien. En los tiros, el xG es mejor medida.
              Sin puesto, los regates, los tiros y los envíos de córners y faltas en contra: ahí la diferencia entre clubes es casi azar.
            </p>
          </>
        );
      }}
    </ValueBlock>
  );
}

function Cell({ v, max, color }: { v: Ranked; max: number; color: string }) {
  return (
    <>
      <td className="w-[18%] py-2.5 pl-5"><ValueBar value={v.value} max={max} color={color} /></td>
      <td className="py-2.5 pl-3 text-right font-medium text-ink">{signed(v.value, 2)}</td>
      <td className="py-2.5 pl-3 text-right"><RankText r={v} /></td>
    </>
  );
}

/** The sentence a reader would take away: the best and the worst rank. */
function Highlights({ cells }: { cells: { key: string; label: string; left: Ranked; right: Ranked }[] }) {
  const all = cells
    // Shots are xG's; "best at failed touches" is not a sentence.
    .filter((c) => c.key !== "shot" && c.key !== "touch")
    .flatMap((c) => [
      { text: c.label, who: "del Espanyol", r: c.left },
      { text: c.label, who: "del rival, en contra", r: c.right },
    ])
    .filter((x) => x.r.rank !== null)
    .sort((x, y) => x.r.rank! - y.r.rank!);
  if (all.length === 0) return null;
  const items = [["Lo mejor", all[0]], ["Lo peor", all[all.length - 1]]] as const;
  return (
    <dl className="grid gap-3 sm:grid-cols-2">
      {items.map(([title, x]) => (
        <div key={title} className="flex items-baseline justify-between gap-3 rounded-row bg-white px-4 py-3">
          <div>
            <dt className="text-[13px] text-slate">{title}</dt>
            <dd className="text-[16px] font-semibold text-ink">{x.text} <span className="font-normal text-slate">{x.who}</span></dd>
          </div>
          <RankText r={x.r} />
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
    <ValueBlock id="0.8" title="Qué jugadas aprovecha mejor"
      dek="Cuánto vale de media cada jugada, según cómo ataca. Se compara con lo que La Liga saca de ese mismo tipo de jugada, no con los otros tipos.">
      {(A, B) => {
        const samples = B ? [A, B] : [A];
        const row = (key: string, types: readonly string[], steady: boolean, sub = false) => (
          <tr key={key} className="border-t border-chalk">
            <th scope="row" className={`py-2.5 text-left font-medium text-ink ${sub ? "pl-5" : ""}`}>
              {key === "set_piece" ? (
                <button type="button" aria-expanded={open} onClick={() => setOpen(!open)} className="rounded-pill text-left font-semibold text-team hover:underline">
                  {PLAY_LABELS[key]} <span aria-hidden="true">{open ? "−" : "+"}</span>
                </button>
              ) : PLAY_LABELS[key] ?? sequenceKind(key)}
            </th>
            {samples.map((s, i) => <FragmentCells key={i} cells={playCells(s.plays(types, steady))} />)}
          </tr>
        );
        return (
          <>
            <div className="overflow-x-auto rounded-row bg-white p-4 sm:p-5">
              <table className={`w-full text-[14px] ${B ? "min-w-[900px]" : "min-w-[560px]"}`}>
                <caption className="sr-only">VAEP por cada 100 jugadas según el tipo de jugada, y diferencia con la media de La Liga</caption>
                <thead className="text-[13px] text-slate">
                  {B && (
                    <tr>
                      <td />
                      {(["A", "B"] as const).map((w) => (
                        <th key={w} scope="colgroup" colSpan={4} className="pb-1 pl-3 font-medium">
                          <span className="flex items-center justify-end gap-2"><SampleDot which={w} /> Muestra {w}</span>
                        </th>
                      ))}
                    </tr>
                  )}
                  <tr>
                    <th scope="col" className="pb-2 text-left font-medium">Tipo de jugada</th>
                    {samples.flatMap((_, i) => ["Por partido", "VAEP / 100", "Sobre la media", "Puesto"].map((h) => (
                      <th key={`${i}${h}`} scope="col" className="pb-2 pl-3 text-right font-medium">{h}</th>
                    )))}
                  </tr>
                </thead>
                <tbody>
                  {PLAY_ROWS.flatMap((g) => [
                    row(g.key, g.types, g.steady),
                    ...(g.key === "set_piece" && open ? g.types.map((t) => row(t, [t], false, true)) : []),
                  ])}
                </tbody>
              </table>
            </div>
            <p className="text-[12px] text-slate">
              VAEP de las acciones del equipo por cada 100 jugadas de ese tipo, sin contar los tiros. En balón parado, la media es la de sus mismos córners, faltas y saques de banda.
              Sin puesto, los tipos en los que la diferencia entre clubes es casi azar. No están los penaltis ni las faltas directas, que son solo un tiro, ni las jugadas que no llegan arriba.
            </p>
          </>
        );
      }}
    </ValueBlock>
  );
}

/** Colour only where the place means something. */
function playCells(p: PlayTypeValue): ReactNode[] {
  return [
    dec(p.count, 1),
    p.value === null ? "—" : signed(p.value, 1),
    p.over === null ? "—" : <span key="o" className="font-semibold" style={{ color: rankInk(p) }}>{signed(p.over, 2)}</span>,
    <RankText key="r" r={p} />,
  ];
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
      dek="Las mismas acciones (pases, centros, conducciones y regates), contadas o valoradas según la zona en la que empiezan. Donde más toca el balón no siempre es donde más daño hace.">
      {(A, B) => {
        const get = (s: ValueSample) => (mode === "n" ? share(s.zones.play_n) : mode === "q" ? quality(s) : per10(s, s.zones.play_v));
        return (
          <>
            <Pills label="Qué muestra el mapa" value={mode} onChange={setMode} options={[["v", "Valor total"], ["q", "Valor por acción"], ["n", "Cantidad"]]} />
            <PitchPair a={get(A)} b={B && get(B)} places={mode === "n" ? 0 : 1} plain={mode === "n"}
              thirds={mode === "q" ? [qualityThirds(A), B && qualityThirds(B)] : undefined}
              title={mode === "n" ? "Porcentaje de las acciones por zona" : mode === "q" ? "VAEP por zona cada 100 acciones" : "VAEP por zona cada 10 partidos"} />
            <p className="text-[12px] text-slate">
              {mode === "n" ? "Cada número: % de las acciones que empiezan en esa zona." : mode === "q" ? `Cada número: VAEP de cada 100 acciones que empiezan en esa zona. El valor total mezcla cuánto juega ahí con lo bien que lo hace; este mide solo lo segundo. En blanco, las zonas con menos de ${ZONE_FLOOR} acciones o con valor cero.` : "Cada número: VAEP de las acciones que empiezan en esa zona, por cada 10 partidos. En rojo, las zonas donde se pierde más de lo que se gana: sin contar los tiros, no rematar desde el centro del área resta."} {ZONE_NOTE}
            </p>
          </>
        );
      }}
    </ValueBlock>
  );
}

// ─── 2.7: what defending is worth ───────────────────────────────────────────

export function ValueOfDefending() {
  return (
    <ValueBlock id="2.7" title="Lo que vale defender"
      dek="Ni el xG ni el xT dan valor a una entrada o a un despeje. El VAEP sí: cuánto peligro quita cada acción defensiva y qué deja preparado para atacar.">
      {(A, B) => (
        <div className={`grid items-center gap-6 ${B ? "" : "lg:grid-cols-[1fr_1.3fr]"}`}>
          <div className="overflow-x-auto rounded-row bg-white p-4">
            <table className="w-full min-w-[360px] text-[14px]">
              <thead className="text-[13px] text-slate">
                <tr>
                  <th scope="col" className="pb-2 text-left font-medium">Acción</th>
                  {(B ? ["A", "B"] : [""]).map((w) => (
                    <th key={w} scope="col" colSpan={3} className="pb-2 text-right font-medium">{w && `${w} · `}por partido · VAEP · puesto</th>
                  ))}
                </tr>
              </thead>
              <tbody>
                {[...DEFEND_GROUPS, { key: "all", label: "Total", families: ["tackle", "interception", "clearance"] as const }].map((g) => (
                  <tr key={g.key} className={`border-t border-chalk ${g.key === "all" ? "font-semibold" : ""}`}>
                    <th scope="row" className="py-2.5 text-left font-medium text-ink">{g.label}</th>
                    {(B ? [A, B] : [A]).map((s, i) => {
                      const v = s.side("f", g.families);
                      return (
                        <FragmentCells key={i} cells={[dec(v.count, 1), signed(v.value, 2), <RankText key="r" r={v} />]} />
                      );
                    })}
                  </tr>
                ))}
              </tbody>
            </table>
            <p className="mt-3 text-[12px] text-slate">
              Solo cuenta lo que se hace con el balón. Cerrar un pase o marcar sin tocarlo no queda en los datos.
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

function FragmentCells({ cells }: { cells: ReactNode[] }) {
  return <>{cells.map((c, i) => <td key={i} className="py-2.5 pl-3 text-right">{c}</td>)}</>;
}

// ─── 3.5: what a loss costs ─────────────────────────────────────────────────

const LOSS_VIEWS = [["all", "Coste total"], ["chance", "Ocasión perdida"], ["risk", "Peligro abierto"]] as const;

export function ValueOfLosses() {
  const [view, setView] = useState<(typeof LOSS_VIEWS)[number][0]>("all");
  return (
    <ValueBlock id="3.5" title="Lo que cuesta cada pérdida"
      dek="No todas las pérdidas son iguales. Perderla arriba cuesta la ocasión que se estaba creando; perderla atrás, el peligro que se abre en contra.">
      {(A, B) => {
        const zones = (s: ValueSample) => per10(s, s.zones.loss_chance.map((c, i) =>
          (view === "risk" ? 0 : c) + (view === "chance" ? 0 : s.zones.loss_risk[i])));
        const rows = [
          ["Coste de cada 100 pérdidas", (s: ValueSample) => s.loss.rate],
          ["Coste total", (s: ValueSample) => s.loss.total],
          ["Ocasión perdida", (s: ValueSample) => s.loss.chance],
          ["Peligro abierto", (s: ValueSample) => s.loss.risk],
        ] as const;
        const shown = B ? [["A", A], ["B", B]] as const : [["", A]] as const;
        return (
          <>
            <div className="grid gap-3 sm:grid-cols-2 lg:grid-cols-5">
              <div className="flex flex-col gap-1.5 rounded-row bg-white p-4">
                <span className="text-[13px] text-slate">Pérdidas por partido</span>
                {shown.map(([w, s]) => (
                  <span key={w} className="flex items-baseline gap-2">{w && <SampleDot which={w} />}<span className="text-[26px] leading-none font-light text-ink">{dec(s.loss.count, 1)}</span></span>
                ))}
              </div>
              {rows.map(([label, get]) => (
                <div key={label} className="flex flex-col gap-1.5 rounded-row bg-white p-4">
                  <span className="text-[13px] text-slate">{label}</span>
                  {shown.map(([w, s]) => (
                    <span key={w} className="flex items-baseline gap-2">
                      {w && <SampleDot which={w} />}
                      <span className="text-[26px] leading-none font-light text-ink">{dec(get(s).value, 2)}</span>
                      <RankText r={get(s)} />
                    </span>
                  ))}
                </div>
              ))}
            </div>
            <Pills label="Qué coste muestra el mapa" value={view} onChange={setView} options={LOSS_VIEWS} />
            <PitchPair a={zones(A)} b={B && zones(B)} places={1} plain title={`${LOSS_VIEWS.find(([k]) => k === view)![1]} por zona cada 10 partidos`} />
            <p className="text-[12px] text-slate">
              Pérdida: un pase, centro, regate o control fallado en juego abierto. Los robos en plena conducción no entran, porque el modelo los apunta como mérito del rival.
              Coste: el VAEP que resta, por partido en las cifras (salvo el de cada 100 pérdidas, que no depende de cuántas haga) y por cada 10 partidos en el mapa, desde donde sale la acción. 1.º es el que menos paga; quien más llega arriba suele pagar más. {ZONE_NOTE}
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

export function Takers() {
  return (
    <ValueBlock id="4.4" title="Quién lanza mejor"
      dek="El valor de cada envío frente a la media de La Liga en ese mismo tipo de lanzamiento. Un buen envío cuenta aunque nadie lo remate.">
      {(A, B) => (
        <>
          <div className={`grid gap-5 ${B ? "lg:grid-cols-2" : ""}`}>
            {(B ? [["A", A], ["B", B]] as const : [["", A]] as const).map(([w, s]) => (
              <div key={w} className="overflow-x-auto rounded-row bg-white p-4">
                {w && <p className="mb-2 flex items-center gap-2 text-[14px] font-medium"><SampleDot which={w} /> Muestra {w}</p>}
                <table className="w-full min-w-[460px] text-[14px]">
                  <thead className="text-[13px] text-slate">
                    <tr>
                      <th scope="col" className="pb-2 text-left font-medium">Lanzador</th>
                      {["Córners", "En corto", "Faltas al área", "Total", "Sobre la media / 100"].map((h) => (
                        <th key={h} scope="col" className="pb-2 pl-3 text-right font-medium">{h}</th>
                      ))}
                    </tr>
                  </thead>
                  <tbody>
                    {s.takers.slice(0, 8).map((t) => {
                      const enough = t.total >= TAKER_FLOOR;
                      return (
                        <tr key={t.id} className="border-t border-chalk">
                          <th scope="row" className="py-2 text-left font-medium text-ink">{t.name}</th>
                          <FragmentCells cells={[num(t.n.corner), num(t.n.corner_short), num(t.n.free_kick), num(t.total),
                            enough && Math.abs(t.over) < AVERAGE_BAND
                              ? <span key="o" className="text-slate">en la media</span>
                              : enough
                              ? <span key="o" className="font-semibold" style={{ color: t.over >= 0 ? "var(--color-good)" : "var(--color-bad)" }}>{signed(t.over, 2)}</span>
                              : <span key="o" className="text-slate">pocos envíos</span>]} />
                        </tr>
                      );
                    })}
                  </tbody>
                </table>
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
