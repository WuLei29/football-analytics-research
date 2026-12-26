"use client";

/**
 * PassFlows — where the ball travels between zones, whoever passes it.
 *
 * Renders: one curved arrow per pair of zones that the team passed between
 * at least `minPasses` times in open play, from the centre of the start zone
 * to the centre of the arrival zone, over a faint fill of where the passes
 * start and the dashed 30-zone grid. Every arrow is a button: hover, focus or
 * tap shows a `HoverCard` (the two zones, the count) and dims the rest.
 * Props: `edges` (`from`/`to` zone_ids, `n`), `origins` (zone_id, n),
 *        `minPasses`, `orientation` (vertical beside the network), `title`.
 *        The lab (block 1.5) adds `maxPasses` (one scale for two samples),
 *        `describe` (its counts are per match) and `arrow` (sample B's head).
 * Data:  `matches/{match_id}.json` -> `flows` (md/WEB_DATA.md §7.1): completed
 *        open-play passes from `gold.pass_receptions` (`restart IS NULL`),
 *        start zone -> pass-end zone, pairs with n >= min_passes only.
 *
 * Why it exists next to `PassNetwork`: a network node is a player's mean
 * position, so a winger who switches flanks mid-match is drawn in the middle,
 * where he never stood. A flow has no player in it; the swap simply moves
 * the arrows to the other flank from that minute on.
 *
 * Look (the author's reference, 12 Nov 2026): thin curved arrows, one ink,
 * nothing written on the pitch. Within DESIGN.md's chart colour mapping that
 * is the team colour, with width AND opacity growing with the count (rule 2:
 * no second hue for "more"); the strongest arrows are drawn last so they sit
 * on top. Each arrow bends to its right, so A -> B and B -> A are two
 * separate curves instead of one line with two heads. Arrowheads come from
 * `VizDefs` (`viz-arrow-flow`, a fixed-size head), which the page must render.
 * The markings are slate rather than chalk and the grid a plain chalk
 * hairline: on a 320 px pitch with thirty arrows, the reference's quiet grid
 * and readable outline are what keep it legible.
 *
 * Owns its <svg> and draws `PitchLines` itself, as `PassNetwork` does: `<Pitch>`
 * is `role="img"` and would hide the buttons. Keyboard: one tab stop, the arrow
 * keys walk the flows from the most used down, and an `aria-live` line repeats
 * the card.
 */

import { useRef, useState, type KeyboardEvent } from "react";

import { matchHover as copy, zoneName } from "@/lib/labels";
import { bentArrow } from "@/lib/viz/arrows";
import { linear } from "@/lib/viz/scale";
import {
  PITCH_VIEWBOX,
  ZONE_X_BOUNDARIES,
  ZONE_Y_BOUNDARIES,
  project,
  projectRect,
  zoneCentre,
  zoneRect,
  type Orientation,
} from "@/lib/viz/pitch";

import { HoverCard } from "./HoverCard";
import { PitchLines } from "./Pitch";

/** One entry of `flows.edges`. `from`/`to` are `zone_id`s of gold.pitch_zones. */
export interface FlowEdge {
  from: number;
  to: number;
  n: number;
}

/** One entry of `flows.origins`: open-play passes started in a zone. */
export interface FlowOrigin {
  zone_id: number;
  n: number;
}

interface PassFlowsProps {
  edges: FlowEdge[];
  origins: FlowOrigin[];
  minPasses: number;
  orientation?: Orientation;
  title: string;
  className?: string;
  /** Top of the width scale; the busiest edge when absent. */
  maxPasses?: number;
  /** The hover card's lines; the pass count when absent. */
  describe?: (edge: FlowEdge) => string[];
  /** Id of the arrowhead marker in `VizDefs`. */
  arrow?: string;
}

const WIDTH: readonly [number, number] = [0.25, 0.95];
const OPACITY: readonly [number, number] = [0.35, 0.95];
/** The underlay stays a whisper: it is context, the arrows are the chart. */
const ORIGIN_OPACITY_MAX = 0.08;
/** The invisible stroke a pointer catches a thin curve by. */
const HIT = 2.6;

export function PassFlows({
  edges,
  origins,
  minPasses,
  orientation = "vertical",
  title,
  className,
  maxPasses,
  describe = (e) => [copy.flowPasses(e.n)],
  arrow = "viz-arrow-flow",
}: PassFlowsProps) {
  const [hot, setHot] = useState<number | null>(null);
  const [focusIndex, setFocusIndex] = useState(0);
  const refs = useRef<(SVGGElement | null)[]>([]);
  const [vx, vy, vw, vh] = PITCH_VIEWBOX[orientation].split(" ").map(Number);

  // Keyboard order and index: most passes first, ties by zone ids (stable).
  const flows = [...edges].sort((p, q) => q.n - p.n || p.from - q.from || p.to - q.to);
  const maxN = maxPasses ?? flows.reduce((m, e) => Math.max(m, e.n), minPasses);
  // Domain starts at the threshold, so the thinnest drawn arrow is the
  // thinnest stroke. One extra pass of span keeps a flat match from dividing by 0.
  const domain: [number, number] = [minPasses, maxN > minPasses ? maxN : minPasses + 1];
  const width = linear(domain, WIDTH);
  const opacity = linear(domain, OPACITY);
  const maxOrigin = origins.reduce((m, o) => Math.max(m, o.n), 0);

  const centre = (zone: number) => {
    const c = zoneCentre(zone);
    return project(orientation, c.x, c.y);
  };
  const shapes = flows.map((e) => bentArrow(centre(e.from), centre(e.to)));
  const label = (i: number) => {
    const e = flows[i];
    return { title: copy.flowTitle(zoneName(e.from), zoneName(e.to)), lines: describe(e) };
  };
  const active = hot !== null ? label(hot) : null;

  function onKey(ev: KeyboardEvent, i: number) {
    const next =
      ev.key === "ArrowRight" || ev.key === "ArrowDown"
        ? Math.min(flows.length - 1, i + 1)
        : ev.key === "ArrowLeft" || ev.key === "ArrowUp"
          ? Math.max(0, i - 1)
          : ev.key === "Home"
            ? 0
            : ev.key === "End"
              ? flows.length - 1
              : null;
    if (next === null) return;
    ev.preventDefault();
    setFocusIndex(next);
    refs.current[next]?.focus();
  }

  // Drawn weakest first, so the busiest flows sit on top of the crossings.
  const drawOrder = flows.map((_, i) => i).reverse();

  return (
    <div className={`relative ${className ?? ""}`}>
      <svg
        viewBox={PITCH_VIEWBOX[orientation]}
        width="100%"
        role="group"
        aria-label={`${title}. ${copy.flowsLabel(flows.length)}`}
        className="block"
        onMouseLeave={() => setHot(null)}
      >
        <g fill="var(--color-team)" aria-hidden="true">
          {origins.map((o) => {
            const r = zoneRect(orientation, o.zone_id);
            return (
              <rect
                key={o.zone_id}
                x={r.x}
                y={r.y}
                width={r.width}
                height={r.height}
                fillOpacity={maxOrigin > 0 ? (o.n / maxOrigin) * ORIGIN_OPACITY_MAX : 0}
              />
            );
          })}
        </g>
        {/* A plain hairline, lighter than the markings: in this chart the
            grid IS the node layout, not a measuring device laid over data,
            so ZoneHeatmap's dashed ZoneGrid would be the loudest thing here. */}
        <g stroke="var(--color-chalk)" strokeWidth={0.18} aria-hidden="true">
          {ZONE_X_BOUNDARIES.slice(1, -1).map((x) => {
            const r = projectRect(orientation, x, 0, x, 68);
            return <line key={`x${x}`} x1={r.x} y1={r.y} x2={r.x + r.width} y2={r.y + r.height} />;
          })}
          {ZONE_Y_BOUNDARIES.slice(1, -1).map((y) => {
            const r = projectRect(orientation, 0, y, 105, y);
            return <line key={`y${y}`} x1={r.x} y1={r.y} x2={r.x + r.width} y2={r.y + r.height} />;
          })}
        </g>
        <PitchLines orientation={orientation} color="var(--color-slate)" opacity={0.55} />

        {drawOrder.map((i) => {
          const e = flows[i];
          const s = shapes[i];
          const lit = hot === null || hot === i;
          const text = label(i);
          return (
            <g
              key={`${e.from}-${e.to}`}
              ref={(el) => {
                refs.current[i] = el;
              }}
              role="button"
              tabIndex={i === focusIndex ? 0 : -1}
              aria-label={[text.title, ...text.lines].join(". ")}
              className="cursor-pointer outline-none"
              onMouseEnter={() => setHot(i)}
              onFocus={() => {
                setHot(i);
                setFocusIndex(i);
              }}
              onBlur={() => setHot(null)}
              onClick={() => setHot(i)}
              onKeyDown={(ev) => onKey(ev, i)}
            >
              <path d={s.d} fill="none" stroke="transparent" strokeWidth={HIT} />
              {/* Opacity on the group, not stroke-opacity on the path: markers
                  ignore the path's stroke-opacity, and a solid head on a faint
                  shaft is exactly the noise this chart avoids. */}
              <g opacity={hot === i ? 1 : lit ? opacity(e.n) : 0.1} pointerEvents="none">
                <path
                  d={s.d}
                  fill="none"
                  stroke="var(--color-team)"
                  strokeWidth={width(e.n)}
                  strokeLinecap="round"
                  markerEnd={`url(#${arrow})`}
                />
              </g>
            </g>
          );
        })}
      </svg>
      {active && hot !== null && (
        <HoverCard
          x={(shapes[hot].mid.x - vx) / vw}
          y={(shapes[hot].mid.y - vy) / vh}
          title={active.title}
          lines={active.lines}
          accent="var(--color-team)"
        />
      )}
      <p aria-live="polite" className="sr-only">
        {active ? [active.title, ...active.lines].join(". ") : ""}
      </p>
    </div>
  );
}
