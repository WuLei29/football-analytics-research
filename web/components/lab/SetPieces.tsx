"use client";

/**
 * SetPieces — the corner blocks and the set-piece explorer of the Balón
 * parado chapter (md/DATA_LAB.md §4.4, §8.4; author's request of 16 Dec 2026).
 *
 * Renders:
 *   `SetPieceTypes` (4.2) — taken, shots and xG a match of each type, for and
 *     against, each with its zone where it tells clubs apart (DATA_LAB §9.9);
 *     goals as a total, and xG per 100.
 *   `CornerHabits` (4.3, on top) — how the corners are taken against La Liga:
 *     four style traits with their label, then three plain shares beside the
 *     league's mean; the rivals' corners are all plain.
 *   `CornerDeliveries` (4.3) — the sample's corners, one column per side
 *     (from the left on the left, from the right on the right). Each column:
 *     the short corners in one line, then an in-swing and an out-swing
 *     panel: every delivery as a thin curve from the flag to where it ended,
 *     the average delivery as a thick arrow, and four discs under it: share
 *     of that side's corners, xG per corner, shots, goals.
 *   `CornerZones` (4.6) — per side, the ten delivery zones twice: where the
 *     corners go (share) and how dangerous each zone is (xG per corner sent
 *     there, with shots and goals). Zones are buttons: one tab stop per map,
 *     arrows walk them, a white readout under the maps gives every number.
 *   `SetPieceExplorer` (4.7) — every set piece of the sample, filtered by
 *     type, for / against, side, swing, zone and result, as a list; the
 *     chosen one drawn with the site's `ChainCard` (list and card: PlayParts).
 * Props: the sample's matches; `f` (for or against) and the ink; the explorer
 *        takes sample B too, behind its own A / B switch.
 * Data:  `LabMatch.setPieces` (`lib/lab/data.ts`): one row per set-piece play
 *        (`gold.plays`), with side, Opta swing tag (Q223 / Q224) and where the
 *        delivery ended. xG, shots and goals are the whole play's, until the
 *        opponent wins the ball (decision of 16 Dec 2026). The drawn chain is
 *        not in the page: the explorer fetches its season's
 *        `lab-set-pieces.json` (WEB_DATA §10c) the first time it opens one.
 *
 * Deviations: copy inline (the lab demo's rule, LabDemo header). The box
 * view is `<Pitch orientation="vertical">` cropped to the box: goal at the
 * top, the attacker's left on the left, which is the vertical projection of
 * `lib/viz/pitch.ts` as it is. The zone maps own their <svg> and draw
 * `PitchLines` themselves, as `SequenceDetail` does, because `<Pitch>` is
 * `role="img"` and would hide their buttons. The trajectories are drawn,
 * not tracked: Opta gives the start and end of a delivery and its swing, so
 * each curve is bent the way its tag says. An opponent's chain in the
 * explorer is drawn in rival ink by overriding `--color-team` on its card;
 * the shot arrowhead (a shared marker) stays team ink.
 */

import { useMemo, useRef, useState, type CSSProperties, type KeyboardEvent, type ReactNode, type RefObject } from "react";

import { dec, num, pct } from "@/lib/format";
import { sequenceEnding } from "@/lib/labels";
import {
  CORNER_ZONE_RECT, CORNER_ZONES, cornerSummary, fromNearFrame, matchContext, SP_TYPES,
  type CornerSide, type CornerSideSummary, type CornerZone, type LabMatch, type SpCell, type SpPlay, type SpType, type Swing,
} from "@/lib/lab/data";
import { CORNER_HABITS, CORNER_SIDE_LABEL, CORNER_ZONE_LABEL, isNoisy, METRIC, SP_LABEL, SWING_LABEL } from "@/lib/lab/metrics";
import { project, projectRect } from "@/lib/viz/pitch";

import { Pitch, PitchLines } from "@/components/viz/Pitch";

import { fmt, Rows, SampleDot, useLab, useReading } from "./LabParts";
import { Pills, PlayCard, PlayList, useChain, type PlayRef } from "./PlayParts";
import { StatTable } from "./StatTable";
import { ZoneText } from "./Zones";

/** The box and a little beyond it, in the vertical pitch's units (goal at the top): the zone maps reach 30 m, the deliveries 25. */
const BOX_VIEWBOX = "-1.5 -3 71 33.5";
const SWING_VIEWBOX = "-1.5 -3 71 28";
const SIDES: CornerSide[] = ["left", "right"];
const SWINGS: Swing[] = ["in", "out"];
/** Under this many corners a zone's danger is not read. */
const MIN_ZONE = 5;

/** A near-frame point (metres across from the corner's touchline, out from the goal line) in SVG units. */
function at(side: CornerSide, u: number, d: number) {
  const p = fromNearFrame(side, u, d);
  return project("vertical", p.x, p.y);
}

function zoneRect(side: CornerSide, z: CornerZone) {
  const r = CORNER_ZONE_RECT[z];
  const a = fromNearFrame(side, r.u0, r.d0);
  const b = fromNearFrame(side, r.u1, r.d1);
  return projectRect("vertical", a.x, a.y, b.x, b.y);
}

/**
 * A delivery as a quadratic curve from the flag. An in-swinger bends toward
 * goal late, so its path bows AWAY from the goal line; an out-swinger bows
 * toward it. Returns the path and the curve's direction at its end.
 */
function delivery(side: CornerSide, swing: Swing, u: number, d: number) {
  const u0 = 0.4;
  const d0 = 0.4;
  const vu = u - u0;
  const vd = d - d0;
  const len = Math.hypot(vu, vd) || 1;
  const bow = (swing === "in" ? 1 : -1) * 0.09 * len;
  const cu = (u0 + u) / 2 + (-vd / len) * bow;
  const cd = Math.max(-0.5, (d0 + d) / 2 + (vu / len) * bow);
  const p0 = at(side, u0, d0);
  const c = at(side, cu, cd);
  const p2 = at(side, u, d);
  return { path: `M${p0.x},${p0.y} Q${c.x},${c.y} ${p2.x},${p2.y}`, end: p2, dir: { x: p2.x - c.x, y: p2.y - c.y } };
}

function arrowHead(end: { x: number; y: number }, dir: { x: number; y: number }, size = 1.7) {
  const l = Math.hypot(dir.x, dir.y) || 1;
  const ux = dir.x / l;
  const uy = dir.y / l;
  const bx = end.x - ux * size;
  const by = end.y - uy * size;
  const w = size * 0.55;
  return `${end.x},${end.y} ${bx - uy * w},${by + ux * w} ${bx + uy * w},${by - ux * w}`;
}

const perCorner = (c: SpCell) => (c.n ? c.xg / c.n : null);
const shotsWord = (n: number) => `${num(n)} ${n === 1 ? "tiro" : "tiros"}`;
const goalsWord = (n: number) => `${num(n)} ${n === 1 ? "gol" : "goles"}`;

// ─── 4.2: by type of set piece ──────────────────────────────────────────────

/** A figure with its zone under it; bare when what separates the clubs is mostly luck, or with too few matches. */
function CellFigure({ metric, which }: { metric: string; which: "A" | "B" }) {
  const { compare, A, B, smallA, smallB } = useLab();
  const small = which === "A" ? smallA : smallB;
  const m = METRIC[metric];
  const r = useReading(m, which);
  return (
    <>
      <span className="flex items-center gap-1.5 font-medium">{compare && <SampleDot which={which} />}{fmt(m.unit, m.get(which === "A" ? A : B!))}</span>
      {!isNoisy(m) && !small && <span className="mt-0.5 block"><ZoneText r={r} which={which} className="max-md:px-1.5 max-md:text-[11px]" /></span>}
    </>
  );
}

const SP_COLUMNS = [
  { key: "taken", label: "Lanzamientos", short: "Lanza" }, { key: "shots", label: "Tiros" }, { key: "xg", label: "xG" },
  { key: "goals", label: "Goles (total)", short: "Goles (total)" }, { key: "per", label: "xG cada 100", short: "xG cada 100" },
];

export function SetPieceTypes() {
  const { A, B, smallA, smallB } = useLab();
  const few = B ? [smallA && "A", smallB && "B"].filter(Boolean).join(" y ") : smallA ? "Espanyol" : "";
  const samples = B ? ([["A", A], ["B", B]] as const) : ([["A", A]] as const);
  return (
    <div className="flex flex-col gap-4">
      {([["A favor", false], ["En contra", true]] as const).map(([title, against]) => (
        <section key={title} className="rounded-row bg-white p-4 sm:p-5">
          <h4 className={`mb-3 text-[16px] font-semibold ${against ? "text-rival-ink" : "text-team"}`}>{title}</h4>
          <StatTable label={`Jugadas a balón parado, ${title.toLowerCase()}`} first="Tipo" columns={SP_COLUMNS}
            grid="md:grid-cols-[minmax(0,1.3fr)_repeat(3,minmax(0,1fr))_minmax(0,0.8fr)_minmax(0,0.8fr)]"
            rows={SP_TYPES.map((type, i) => {
              const keys = against
                ? [`sp_ag_taken_${type}`, `sp_ag_shots_${type}`, `sp_ag_xg_${type}`]
                : [type === "corner" ? "corners_pm" : `sp_taken_${type}`, `shots_${type}`, `sp_xg_${type}`];
              return {
                key: type, name: SP_LABEL[type],
                lines: samples.map(([which, t]) => {
                  const [taken, , xg, goals] = t.sp[i].slice(against ? 4 : 0);
                  return {
                    key: which, label: B ? `muestra ${which}` : undefined,
                    cells: [
                      ...keys.map((k) => <CellFigure key={k} metric={k} which={which} />),
                      num(goals), <span key="per" className="text-slate">{taken ? dec((100 * xg) / taken, 1) : "—"}</span>,
                    ],
                  };
                }),
              };
            })} />
        </section>
      ))}
      <p className="max-w-[110ch] text-[12px] text-slate">
        {few && <><span className="font-semibold text-ink">{B ? `Muestra ${few}: pocos partidos` : "Pocos partidos"}</span> para comparar con La Liga. </>}
        {(B ? !(smallA && smallB) : !smallA) && "Las cifras sin etiqueta cambian tanto por azar que no sirven para comparar clubes: pasa con casi todo lo que concede y con el xG de los córners. "}
        xG, tiros y goles: los de toda la jugada, hasta que el rival se hace con el balón.
      </p>
    </div>
  );
}

// ─── 4.3: how the corners are taken ─────────────────────────────────────────

/** A share of the corners and, in slate, what La Liga does. */
function PlainShare({ metric, which }: { metric: string; which: "A" | "B" }) {
  const { compare, A, B } = useLab();
  const m = METRIC[metric];
  const r = useReading(m, which);
  return (
    <span className="flex flex-wrap items-center gap-x-1.5">
      {compare && <SampleDot which={which} />}
      <span className="font-medium text-ink">{fmt(m.unit, m.get(which === "A" ? A : B!))}</span>
      {r && <span className="text-[13px] text-slate">La Liga, {fmt(m.unit, r.mean)}</span>}
    </span>
  );
}

const LABELLED = 4;

export function CornerHabits({ own }: { own: boolean }) {
  const { compare } = useLab();
  const plain = own ? CORNER_HABITS.slice(LABELLED) : CORNER_HABITS;
  return (
    <div className="mb-6 flex flex-col gap-4 rounded-row bg-white p-4 sm:p-5">
      <h4 className="text-[16px] font-semibold text-ink">{own ? "Sus costumbres, frente a La Liga" : "Lo que hacen los rivales"} <span className="font-normal text-slate">(% de los córners)</span></h4>
      {own && <Rows keys={CORNER_HABITS.slice(0, LABELLED).map(({ key }) => `corner_${key}`)} columns={2} />}
      <dl className={`grid gap-x-8 gap-y-3 text-[14px] sm:grid-cols-2 lg:grid-cols-3 ${own ? "border-t border-chalk pt-4" : ""}`}>
        {plain.map(({ key, label }) => (
          <div key={key} className="flex flex-col gap-0.5">
            <dt className="text-slate">{label}</dt>
            <dd className="flex flex-col gap-1">
              {(compare ? (["A", "B"] as const) : (["A"] as const)).map((w) => <PlainShare key={w} metric={`corner_${own ? "" : "ag_"}${key}`} which={w} />)}
            </dd>
          </div>
        ))}
      </dl>
      <p className="max-w-[110ch] text-[12px] text-slate">
        Son maneras de lanzar, ni buenas ni malas. Al primer palo: a la mitad de la portería más cercana al banderín, hasta el punto de penalti.{own ? "" : " Cada rival lanza a su manera, así que aquí no hay etiquetas."}
      </p>
    </div>
  );
}

function Disc({ value, label, filled, color }: { value: string; label: string; filled?: boolean; color: string }) {
  return (
    <div className="flex flex-col items-center gap-1">
      <span
        className="flex h-[60px] w-[60px] items-center justify-center rounded-full border-2 text-[15px] font-semibold tabular-nums"
        style={filled ? { background: color, borderColor: color, color: "white" } : { borderColor: color, background: "white" }}
      >
        {value}
      </span>
      <span className="text-[12px] text-slate">{label}</span>
    </div>
  );
}

function SwingPanel({ side, swing, s, color }: { side: CornerSide; swing: Swing; s: CornerSideSummary; color: string }) {
  const c = s.swing[swing];
  const curves = c.ends.map((e) => delivery(side, swing, e.u, e.d));
  const mean = c.ends.length
    ? delivery(side, swing, c.ends.reduce((a, e) => a + e.u, 0) / c.ends.length, c.ends.reduce((a, e) => a + e.d, 0) / c.ends.length)
    : null;
  const flag = at(side, 0, 0);
  const xgpc = perCorner(c);
  const title = `${SWING_LABEL[swing]} ${CORNER_SIDE_LABEL[side].toLowerCase()}: ${c.n} córners, ${shotsWord(c.shots)}, ${dec(c.xg, 2)} xG, ${goalsWord(c.goals)}`;
  return (
    <figure className="flex flex-col gap-2 rounded-row bg-white p-3">
      <figcaption className="text-[14px] font-semibold text-ink">
        {SWING_LABEL[swing]} <span className="font-normal text-slate">({c.n})</span>
      </figcaption>
      <Pitch orientation="vertical" viewBox={SWING_VIEWBOX} title={title}>
        {curves.map((k, i) => (
          <g key={i}>
            <path d={k.path} fill="none" stroke="var(--color-slate)" strokeOpacity={0.4} strokeWidth={0.22} />
            <circle cx={k.end.x} cy={k.end.y} r={0.35} fill="var(--color-slate)" fillOpacity={0.55} />
          </g>
        ))}
        {mean && (
          <g>
            <path d={mean.path} fill="none" stroke={color} strokeWidth={0.75} strokeLinecap="round" />
            <polygon points={arrowHead(mean.end, mean.dir)} fill={color} />
          </g>
        )}
        <circle cx={flag.x} cy={flag.y} r={0.8} fill="var(--color-ink)" />
      </Pitch>
      <div className="flex flex-wrap justify-center gap-x-5 gap-y-2 pt-1">
        <Disc value={s.n ? pct((100 * c.n) / s.n, 0) : "—"} label="Uso" color={color} />
        <Disc value={xgpc === null ? "—" : dec(xgpc, 3)} label="xG por córner" filled color={color} />
        <Disc value={num(c.shots)} label="Tiros" color={color} />
        <Disc value={num(c.goals)} label="Goles" color={color} />
      </div>
    </figure>
  );
}

export function CornerDeliveries({ matches, f, color }: { matches: LabMatch[]; f: boolean; color: string }) {
  const sum = useMemo(() => cornerSummary(matches, f), [matches, f]);
  return (
    <div className="flex flex-col gap-3">
      <div className="grid gap-5 md:grid-cols-2">
        {SIDES.map((side) => {
          const s = sum[side];
          const sx = perCorner(s.short);
          return (
            <div key={side} className="flex flex-col gap-3">
              <div>
                <h4 className="text-[16px] font-semibold text-ink">
                  {CORNER_SIDE_LABEL[side]} <span className="font-normal text-slate">· {s.n} córners</span>
                </h4>
                <p className="text-[13px] text-slate">
                  En corto: {s.short.n} ({s.n ? pct((100 * s.short.n) / s.n, 0) : "—"}) · {sx === null ? "—" : dec(sx, 3)} xG por córner · {shotsWord(s.short.shots)} · {goalsWord(s.short.goals)}
                  {s.untagged > 0 && <> · sin rosca registrada: {s.untagged}</>}
                </p>
              </div>
              {SWINGS.map((sw) => <SwingPanel key={sw} side={side} swing={sw} s={s} color={color} />)}
            </div>
          );
        })}
      </div>
      <p className="text-[12px] text-slate">
        Curvas finas: cada córner, del banderín a donde acabó el envío; la flecha gruesa, el envío medio. La curva está dibujada según la rosca que anota Opta (cerrado hacia la portería, abierto hacia fuera), no medida. Uso: parte de los córners de ese lado. xG, tiros y goles: los de toda la jugada hasta que el rival se hace con el balón.
      </p>
    </div>
  );
}

// ─── 4.6: where they arrive, and what each zone is worth ────────────────────

type ZoneMode = "dist" | "danger";

/** Half the white gap between two zone cells, in metres; the markings (0.4 wide) sit in it. */
const GAP = 0.2;
/** Fill opacity of a cell: a pale floor, so an empty zone still reads as a zone. */
const ramp = (v: number, max: number) => 0.06 + (0.72 * v) / max;

function ZoneMap({
  side, s, mode, color, active, setActive, refs, label,
}: {
  side: CornerSide;
  s: CornerSideSummary;
  mode: ZoneMode;
  color: string;
  active: CornerZone | null;
  setActive: (z: CornerZone | null) => void;
  refs: RefObject<(SVGRectElement | null)[]>;
  label: string;
}) {
  const value = (z: CornerZone) => {
    const c = s.zones[z];
    if (mode === "dist") return s.n ? c.n / s.n : 0;
    return c.n >= MIN_ZONE ? c.xg / c.n : null;
  };
  const vals = CORNER_ZONES.map(value);
  const max = Math.max(...vals.map((v) => v ?? 0), 1e-9);
  const goal = [30.34, 37.66].map((y) => project("vertical", 105, y));
  const box = projectRect("vertical", 88.5, 13.84, 105, 54.16);
  const sixYard = projectRect("vertical", 99.5, 24.84, 105, 43.16);
  const tab = active ? CORNER_ZONES.indexOf(active) : 0;
  const onKey = (e: KeyboardEvent<SVGRectElement>, i: number) => {
    const step = e.key === "ArrowRight" || e.key === "ArrowDown" ? 1 : e.key === "ArrowLeft" || e.key === "ArrowUp" ? -1 : 0;
    if (e.key === "Escape") { setActive(null); return; }
    if (!step) return;
    e.preventDefault();
    const j = (i + step + CORNER_ZONES.length) % CORNER_ZONES.length;
    setActive(CORNER_ZONES[j]);
    refs.current[j]?.focus();
  };
  return (
    <svg viewBox={BOX_VIEWBOX} width="100%" className="block rounded-row bg-white" role="group" aria-label={label}>
      {CORNER_ZONES.map((z, i) => {
        const r = zoneRect(side, z);
        const v = vals[i];
        const c = s.zones[z];
        const share = s.n ? (100 * c.n) / s.n : 0;
        const read = mode === "dist"
          ? `${CORNER_ZONE_LABEL[z]}: ${pct(share, 0)} de los córners (${c.n})`
          : v === null
            ? `${CORNER_ZONE_LABEL[z]}: solo ${c.n} córners, pocos para leer el peligro`
            : `${CORNER_ZONE_LABEL[z]}: ${dec(v, 3)} xG por córner, ${shotsWord(c.shots)}, ${goalsWord(c.goals)} en ${c.n} córners`;
        return (
          <rect
            key={z}
            ref={(el) => { refs.current[i] = el; }}
            x={r.x + GAP} y={r.y + GAP} width={r.width - 2 * GAP} height={r.height - 2 * GAP} rx={0.5}
            fill={v === null ? "var(--color-panel)" : color}
            fillOpacity={v === null ? 1 : ramp(v, max)}
            role="button" tabIndex={i === tab ? 0 : -1} aria-label={read}
            onMouseEnter={() => setActive(z)} onFocus={() => setActive(z)}
            onKeyDown={(e) => onKey(e, i)}
            style={{ outline: "none", cursor: "default" }}
          />
        );
      })}
      {/* The markings in the card's white: they fall on the gaps between
          cells. On top, the penalty area and six-yard box as thin ink lines
          (author, 22 Dec 2026: the area must be delimited); their edges are
          zone edges, so they run along the gaps and cover no cell. */}
      <g pointerEvents="none">
        <PitchLines orientation="vertical" color="white" />
        <g fill="none" stroke="var(--color-ink)" strokeOpacity={0.6} strokeWidth={0.2}>
          <rect {...box} />
          <rect {...sixYard} />
        </g>
        <line x1={goal[0].x} y1={goal[0].y} x2={goal[1].x} y2={goal[1].y} stroke="var(--color-ink)" strokeWidth={0.7} strokeLinecap="round" />
      </g>
      {active && (() => {
        const r = zoneRect(side, active);
        return <rect x={r.x + GAP} y={r.y + GAP} width={r.width - 2 * GAP} height={r.height - 2 * GAP} rx={0.5} fill="none" stroke="var(--color-ink)" strokeWidth={0.22} pointerEvents="none" />;
      })()}
      <g pointerEvents="none" textAnchor="middle" className="tabular-nums">
        {CORNER_ZONES.map((z, i) => {
          const r = zoneRect(side, z);
          const v = vals[i];
          const c = s.zones[z];
          const dark = v !== null && ramp(v, max) > 0.5;
          const ink = dark ? "white" : "var(--color-ink)";
          const cx = r.x + r.width / 2;
          const cy = r.y + r.height / 2;
          if (mode === "dist") {
            return <text key={z} x={cx} y={cy + 0.6} fontSize={1.7} fill={ink} fontWeight={500}>{pct(s.n ? (100 * c.n) / s.n : 0, 0)}</text>;
          }
          if (v === null) {
            return <text key={z} x={cx} y={cy + 0.5} fontSize={1.5} fill="var(--color-slate)">—</text>;
          }
          return (
            <text key={z} x={cx} y={cy - 0.1} fontSize={1.6} fill={ink} fontWeight={500}>
              {dec(v, 3)}
              <tspan x={cx} dy={1.75} fontSize={1.1} fontWeight={400} fillOpacity={0.8}>{c.shots} T · {c.goals} G</tspan>
            </text>
          );
        })}
      </g>
    </svg>
  );
}

function ZoneSide({ side, s, color }: { side: CornerSide; s: CornerSideSummary; color: string }) {
  const [active, setActive] = useState<CornerZone | null>(null);
  const distRefs = useRef<(SVGRectElement | null)[]>([]);
  const dangerRefs = useRef<(SVGRectElement | null)[]>([]);
  const c = active ? s.zones[active] : null;
  return (
    <div className="flex flex-col gap-3" onMouseLeave={() => setActive(null)}>
      <h4 className="text-[16px] font-semibold text-ink">
        {CORNER_SIDE_LABEL[side]} <span className="font-normal text-slate">· {s.n} córners</span>
      </h4>
      <figure className="flex flex-col gap-1">
        <figcaption className="text-[14px] font-medium text-ink">Distribución: adónde llegan</figcaption>
        <ZoneMap side={side} s={s} mode="dist" color={color} active={active} setActive={setActive} refs={distRefs}
          label={`Distribución de los córners ${CORNER_SIDE_LABEL[side].toLowerCase()}, diez zonas. Las flechas las recorren.`} />
      </figure>
      <figure className="flex flex-col gap-1">
        <figcaption className="text-[14px] font-medium text-ink">Peligro: xG por córner enviado a cada zona</figcaption>
        <ZoneMap side={side} s={s} mode="danger" color={color} active={active} setActive={setActive} refs={dangerRefs}
          label={`Peligro de los córners ${CORNER_SIDE_LABEL[side].toLowerCase()} por zona, diez zonas. Las flechas las recorren.`} />
      </figure>
      <p aria-live="polite" className="min-h-[44px] rounded-row bg-white px-3 py-2 text-[13px] text-ink">
        {active && c ? (
          <>
            <span className="font-semibold">{CORNER_ZONE_LABEL[active]}</span> · {c.n} córners ({s.n ? pct((100 * c.n) / s.n, 0) : "—"}) · {shotsWord(c.shots)} · {dec(c.xg, 2)} xG · {goalsWord(c.goals)}
            {c.n >= MIN_ZONE ? <> · <span className="font-semibold">{dec(c.xg / c.n, 3)} xG por córner</span></> : <> · pocos córners para leer el peligro</>}
          </>
        ) : (
          <span className="text-slate">Pasa el cursor por una zona, o entra en el mapa con Tab y recórrelo con las flechas.</span>
        )}
      </p>
    </div>
  );
}

export function CornerZones({ matches, f, color }: { matches: LabMatch[]; f: boolean; color: string }) {
  const sum = useMemo(() => cornerSummary(matches, f), [matches, f]);
  return (
    <div className="flex flex-col gap-3">
      <div className="grid gap-5 md:grid-cols-2">
        {SIDES.map((side) => <ZoneSide key={side} side={side} s={sum[side]} color={color} />)}
      </div>
      <p className="text-[12px] text-slate">
        Diez zonas sobre las líneas del área: área pequeña y hasta el punto de penalti, cada una partida en primer y segundo palo (el primer palo es siempre el del lanzador); frontal, los dos laterales del área, el rechace fuera del área, en corto y el lado lejano fuera del área. Peligro: xG de la jugada por córner enviado a la zona; T tiros, G goles. Con menos de {MIN_ZONE} córners la zona queda en gris.
      </p>
    </div>
  );
}

// ─── 4.7: the set-piece explorer ────────────────────────────────────────────

type Row = { p: SpPlay; m: LabMatch; context: string };

function cornerTag(p: SpPlay): string | null {
  if (p.type !== "corner" || !p.side) return null;
  const side = p.side === "left" ? "Izq." : "Dcha.";
  const how = p.zone === "short" ? "en corto" : p.swing ? SWING_LABEL[p.swing].toLowerCase() : "sin rosca";
  return `${side} · ${how}`;
}

export function SetPieceExplorer({ team, matchesA, matchesB }: { team: string; matchesA: LabMatch[]; /** Comparison mode: sample B, behind an A / B switch. */ matchesB?: LabMatch[] }) {
  const [sample, setSample] = useState<"A" | "B">("A");
  const matches = matchesB && sample === "B" ? matchesB : matchesA;
  const [type, setType] = useState<"all" | SpType>("corner");
  const [who, setWho] = useState<"f" | "a">("f");
  const [side, setSide] = useState<"all" | CornerSide>("all");
  const [swing, setSwing] = useState<"all" | Swing | "short">("all");
  const [zone, setZone] = useState<"all" | CornerZone>("all");
  const [result, setResult] = useState<"all" | "shot" | "goal">("all");
  const [order, setOrder] = useState<"xg" | "time">("xg");
  const [picked, setPicked] = useState<string | null>(null);

  const all: Row[] = useMemo(
    () => matches.flatMap((m) => m.setPieces.map((p) => ({
      p, m, context: `${matchContext(m)}${p.f ? "" : " · en contra"}`,
    }))),
    [matches],
  );
  const corner = type === "corner";
  const rows = useMemo(() => {
    const out = all.filter(({ p }) =>
      (type === "all" || p.type === type)
      && p.f === (who === "f")
      && (!corner || side === "all" || p.side === side)
      && (!corner || swing === "all" || (swing === "short" ? p.zone === "short" : p.swing === swing))
      && (!corner || zone === "all" || p.zone === zone)
      && (result === "all" || (result === "shot" ? p.shots > 0 : p.goals > 0)));
    return order === "xg"
      ? out.sort((a, b) => b.p.xg - a.p.xg || b.p.goals - a.p.goals)
      : out.sort((a, b) => a.m.season.localeCompare(b.m.season) || a.m.md - b.m.md || a.p.minute - b.p.minute);
  }, [all, type, who, corner, side, swing, zone, result, order]);
  const chosen = rows.find((r) => r.p.id === picked) ?? rows[0] ?? null;
  const play: PlayRef | null = chosen && { id: chosen.p.id, type: chosen.p.type, season: chosen.m.season, context: chosen.context };
  const chain = useChain(team, play);
  const tot = rows.reduce((a, { p }) => ({ shots: a.shots + p.shots, xg: a.xg + p.xg, goals: a.goals + p.goals }), { shots: 0, xg: 0, goals: 0 });
  const rival = { "--color-team": "var(--color-rival)" } as CSSProperties;

  const selectCls = "cursor-pointer appearance-none rounded-pill bg-white py-1 pr-7 pl-3 text-[13px] font-semibold text-team hover:bg-spot-deep";
  let filters: ReactNode = null;
  if (corner) {
    filters = (
      <>
        <Pills label="Lado" value={side} onChange={setSide} options={[["all", "Los dos"], ["left", "Izquierda"], ["right", "Derecha"]]} />
        <Pills label="Rosca" value={swing} onChange={setSwing} options={[["all", "Todas"], ["in", SWING_LABEL.in], ["out", SWING_LABEL.out], ["short", "En corto"]]} />
        <label className="flex min-w-0 max-w-full items-center gap-2 text-[13px] text-slate">
          Zona
          <select className={`${selectCls} min-w-0`} value={zone} onChange={(e) => setZone(e.target.value as "all" | CornerZone)}>
            <option value="all">Todas</option>
            {CORNER_ZONES.map((z) => <option key={z} value={z}>{CORNER_ZONE_LABEL[z]}</option>)}
          </select>
        </label>
      </>
    );
  }

  return (
    <div className="flex flex-col gap-4">
      <div className="flex flex-col gap-2 rounded-row bg-white p-3">
        <Pills label="Tipo" value={type} onChange={(v) => { setType(v); setPicked(null); }}
          options={[["all", "Todas"], ...SP_TYPES.map((t) => [t, SP_LABEL[t]] as [SpType, string])]} />
        <div className="flex flex-wrap gap-x-5 gap-y-2">
          <Pills label="Quién" value={who} onChange={(v) => { setWho(v); setPicked(null); }} options={[["f", "A favor"], ["a", "En contra"]]} />
          <Pills label="Resultado" value={result} onChange={setResult} options={[["all", "Todas"], ["shot", "Con tiro"], ["goal", "Gol"]]} />
          <Pills label="Orden" value={order} onChange={setOrder} options={[["xg", "Más peligro"], ["time", "Por fecha"]]} />
          {matchesB && <Pills label="Muestra" value={sample} onChange={(v) => { setSample(v); setPicked(null); }} options={[["A", "A"], ["B", "B"]]} />}
        </div>
        {filters && <div className="flex flex-wrap gap-x-5 gap-y-2">{filters}</div>}
      </div>

      <div className="grid gap-5 lg:grid-cols-[minmax(0,1fr)_minmax(0,1.15fr)]">
        <PlayList
          chosen={chosen?.p.id ?? null} onPick={setPicked}
          summary={<><span className="font-semibold text-ink">{rows.length} jugadas</span> · {shotsWord(tot.shots)} · {dec(tot.xg, 2)} xG · {goalsWord(tot.goals)}</>}
          rows={rows.map(({ p, context }) => {
            const tag = cornerTag(p);
            return {
              id: p.id, clock: `${p.minute}'`, shots: p.shots, goals: p.goals, value: `${dec(p.xg, 2)} xG`,
              title: <>{SP_LABEL[p.type]}{tag ? <span className="font-normal text-slate"> · {tag}</span> : null}</>,
              detail: `${context} · ${p.taker ?? "—"}${p.contact && p.contact !== p.taker ? ` → ${p.contact}` : ""}`,
            };
          })}
        />
        <div style={chosen && !chosen.p.f ? rival : undefined}>
          {chosen && play ? (
            <>
              <PlayCard play={play} chain={chain} />
              <p className="mt-2 px-1 text-[13px] text-slate">
                Lanza {chosen.p.taker ?? "—"}
                {chosen.p.contact ? (chosen.p.contact !== chosen.p.taker ? `; primer contacto: ${chosen.p.contact}` : "") : "; el primer contacto es del rival"}
                {chain ? ` · ${sequenceEnding(chain.outcome, chain.end_action)}` : ""}
                {chosen.p.zone ? ` · llega a: ${CORNER_ZONE_LABEL[chosen.p.zone].toLowerCase()}` : ""}
              </p>
            </>
          ) : (
            <p className="rounded-row bg-white p-6 text-[14px] text-slate">Elige otros filtros para ver una jugada.</p>
          )}
        </div>
      </div>
      <p className="text-[12px] text-slate">
        Todas las jugadas a balón parado de la muestra. En contra, la jugada del rival se dibuja hacia la portería que ataca (la nuestra) y en su color. Lado, rosca y zona, solo en córners.
      </p>
    </div>
  );
}
