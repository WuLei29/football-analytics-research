"use client";

/**
 * Blackboard — the pitch the reader draws a play on (md/SEQUENCE_LAB.md §2).
 *
 * Renders: a horizontal pitch cut in 3, 9 or 30 zones, the steps as numbered
 * team discs on their zones joined by arrows; beside it one card per step
 * (its zones, its action, "Portero") and the three search switches.
 * Props: `grid`, `pattern` and their setters; the state lives in
 *        `SequenceLab`, which also keeps it in the URL.
 * Data:  none: it draws the question, not an answer.
 *
 * A tap adds a step. With a step open for editing ("Zonas") a tap adds or
 * removes that zone instead, so a step can be "any of these zones".
 *
 * Owns its <svg> and draws `PitchLines` itself, as `SequenceDetail` does:
 * `<Pitch>` is `role="img"` and would hide the zone buttons. Keyboard as
 * `MatchMap`: one tab stop, arrows walk the grid.
 */

import { useRef, useState, type KeyboardEvent } from "react";

import { PitchLines } from "@/components/viz/Pitch";
import { sequenceLab as copy, zoneName } from "@/lib/labels";
import { CELLS, cellsOf, centroid, GRIDS, MAX_STEPS, NO_PATTERN, type Cell, type GridSize } from "@/lib/sequence-lab/board";
import { ACTIONS, type ActionKey, type Pattern, type Step } from "@/lib/sequence-lab/match";
import { PITCH_VIEWBOX, project, projectRect } from "@/lib/viz/pitch";

export const cellName = (grid: GridSize, c: Cell) =>
  grid === 30 ? zoneName((c.col + 1) * 10 + c.row + 1) : copy.cellName(grid, c.col, c.row);

function stepZones(grid: GridSize, s: Step): string {
  const cells = cellsOf(grid, s.zones);
  return cells.length === 1 ? cellName(grid, cells[0]) : copy.zones(cells.length);
}

export function Blackboard({
  grid,
  onGrid,
  pattern,
  onPattern,
}: {
  grid: GridSize;
  onGrid: (g: GridSize) => void;
  pattern: Pattern;
  onPattern: (p: Pattern) => void;
}) {
  const [editing, setEditing] = useState<number | null>(null);
  const [focus, setFocus] = useState(0);
  const refs = useRef<(SVGGElement | null)[]>([]);
  const { steps } = pattern;
  const open = editing !== null && editing < steps.length ? editing : null;
  const cells = CELLS[grid];
  const at = Math.min(focus, cells.length - 1);

  const setSteps = (next: Step[]) => onPattern({ ...pattern, steps: next });
  const patch = (i: number, change: Partial<Step>) => setSteps(steps.map((s, k) => (k === i ? { ...s, ...change } : s)));

  function tap(c: Cell) {
    if (open === null) {
      if (steps.length < MAX_STEPS) setSteps([...steps, { zones: c.mask, action: null, gk: false }]);
      return;
    }
    const has = (steps[open].zones & c.mask) !== 0;
    const zones = has ? steps[open].zones & ~c.mask : steps[open].zones | c.mask;
    // A step with no zone left would match nothing: keep the last one.
    if (zones) patch(open, { zones });
  }

  function remove(i: number) {
    setEditing(null);
    setSteps(steps.filter((_, k) => k !== i));
  }

  function onKey(e: KeyboardEvent, i: number) {
    if (e.key === "Enter" || e.key === " ") {
      e.preventDefault();
      tap(cells[i]);
      return;
    }
    if (e.key === "Backspace") {
      e.preventDefault();
      if (steps.length) remove(steps.length - 1);
      return;
    }
    const move = { ArrowRight: [1, 0], ArrowLeft: [-1, 0], ArrowUp: [0, 1], ArrowDown: [0, -1] }[e.key];
    if (!move) return;
    e.preventDefault();
    const next = cells.findIndex((c) => c.col === cells[i].col + move[0] && c.row === cells[i].row + move[1]);
    if (next < 0) return;
    setFocus(next);
    refs.current[next]?.focus();
  }

  const points = steps.map((s) => centroid(s.zones)).map((c) => project("horizontal", c.x, c.y));
  // Two steps on the same spot: the later one sits beside it.
  points.forEach((p, i) => {
    while (points.slice(0, i).some((q) => Math.hypot(q.x - p.x, q.y - p.y) < 5)) p.x += 6;
  });

  const hint = open !== null ? copy.editing(open + 1) : steps.length === 0 ? copy.empty : steps.length < MAX_STEPS ? copy.adding : copy.full(MAX_STEPS);

  return (
    <div className="grid grid-cols-1 gap-6 lg:grid-cols-[minmax(0,1.75fr)_minmax(0,1fr)] lg:gap-8">
      <div>
        <div className="mb-3 flex flex-wrap items-center justify-between gap-3">
          <p className="text-[14px] text-slate" aria-live="polite">
            {hint}
          </p>
          <div role="group" aria-label={copy.gridLabel} className="flex gap-1 rounded-full bg-panel-deep p-1">
            {GRIDS.map((g) => (
              <button
                key={g}
                type="button"
                aria-pressed={g === grid}
                onClick={() => onGrid(g)}
                className={`rounded-full px-3.5 py-1.5 text-[14px] font-semibold transition-colors ${
                  g === grid ? "bg-team text-white" : "hover:bg-chalk"
                }`}
              >
                {copy.grids[g]}
              </button>
            ))}
          </div>
        </div>

        <svg
          viewBox={PITCH_VIEWBOX.horizontal}
          width="100%"
          style={{ display: "block" }}
          role="group"
          aria-label={`${copy.boardPitch}. ${copy.boardHint}`}
        >
          {cells.map((c, i) => {
            const r = projectRect("horizontal", c.x0, c.y0, c.x1, c.y1);
            const inSteps = steps.flatMap((s, k) => (s.zones & c.mask ? [k + 1] : []));
            const on = open !== null ? (steps[open].zones & c.mask) !== 0 : inSteps.length > 0;
            return (
              <g
                key={c.key}
                ref={(el) => {
                  refs.current[i] = el;
                }}
                role="button"
                tabIndex={i === at ? 0 : -1}
                aria-label={cellName(grid, c) + copy.cellInSteps(inSteps)}
                onClick={() => {
                  setFocus(i);
                  tap(c);
                }}
                onKeyDown={(e) => onKey(e, i)}
                className="group cursor-pointer outline-none"
              >
                <rect
                  x={r.x + 0.35}
                  y={r.y + 0.35}
                  width={r.width - 0.7}
                  height={r.height - 0.7}
                  rx={1.2}
                  className={`stroke-transparent transition-[fill] group-focus-visible:stroke-team ${
                    on ? "fill-team/20 group-hover:fill-team/30" : "fill-white group-hover:fill-spot"
                  }`}
                  strokeWidth={0.6}
                />
              </g>
            );
          })}
          <g pointerEvents="none">
            <PitchLines orientation="horizontal" color="var(--color-slate)" opacity={0.45} />
            {points.slice(1).map((p, i) => {
              const from = points[i];
              const d = Math.hypot(p.x - from.x, p.y - from.y) || 1;
              const [ux, uy] = [(p.x - from.x) / d, (p.y - from.y) / d];
              return (
                <line
                  key={i}
                  x1={from.x + ux * 3.2}
                  y1={from.y + uy * 3.2}
                  x2={p.x - ux * 4.4}
                  y2={p.y - uy * 4.4}
                  stroke="var(--color-team)"
                  strokeWidth={0.6}
                  strokeLinecap="round"
                  strokeDasharray={pattern.consecutive ? undefined : "1.4 1.6"}
                  markerEnd="url(#viz-arrow-flow)"
                />
              );
            })}
            {points.map((p, i) => (
              <g key={i}>
                <circle cx={p.x} cy={p.y} r={2.7} fill="var(--color-team)" stroke="#fff" strokeWidth={open === i ? 0.9 : 0.4} />
                <text x={p.x} y={p.y} dy="0.35em" textAnchor="middle" fontSize={3.1} fontWeight={600} fill="#fff">
                  {i + 1}
                </text>
              </g>
            ))}
          </g>
        </svg>
        <p aria-hidden="true" className="mt-2 flex items-center justify-center gap-2 text-[13px] text-slate">
          {copy.attack}
          <svg viewBox="0 0 28 8" width="28" height="8" fill="none" stroke="currentColor" strokeWidth="1.6" strokeLinecap="round" strokeLinejoin="round">
            <path d="M1 4h25M22.5 1L26 4l-3.5 3" />
          </svg>
        </p>
      </div>

      <div className="flex flex-col">
        <div className="flex min-h-[32px] items-center justify-between gap-3">
          <h3 className="text-[18px] font-semibold tracking-[-0.01em]">{copy.steps}</h3>
          {steps.length > 0 && (
            <button
              type="button"
              onClick={() => {
                setEditing(null);
                onPattern(NO_PATTERN);
              }}
              className="rounded-full px-3 py-1.5 text-[14px] font-semibold text-team transition-colors hover:bg-panel-deep"
            >
              {copy.clearBoard}
            </button>
          )}
        </div>

        <ol className="mt-3 flex flex-col gap-2">
          {steps.map((s, i) => (
            <li key={i} className={`rounded-row p-3 transition-colors ${open === i ? "bg-white" : "bg-panel-deep"}`}>
              <div className="flex items-center gap-2.5">
                <span aria-hidden="true" className="flex size-6 shrink-0 items-center justify-center rounded-full bg-team text-[13px] font-semibold text-white">
                  {i + 1}
                </span>
                <span className="min-w-0 flex-1 text-[15px] leading-tight font-semibold">{stepZones(grid, s)}</span>
                <button
                  type="button"
                  aria-pressed={open === i}
                  aria-label={copy.editStep(i + 1)}
                  onClick={() => setEditing(open === i ? null : i)}
                  className={`rounded-full px-3 py-1 text-[13px] font-semibold transition-colors ${
                    open === i ? "bg-team text-white hover:bg-team-deep" : "text-team hover:bg-chalk"
                  }`}
                >
                  {open === i ? copy.doneStep : copy.editZones}
                </button>
                <button
                  type="button"
                  aria-label={copy.removeStep(i + 1)}
                  onClick={() => remove(i)}
                  className="flex size-7 items-center justify-center rounded-full text-slate transition-colors hover:bg-chalk hover:text-ink"
                >
                  <svg viewBox="0 0 10 10" width="10" height="10" stroke="currentColor" strokeWidth="1.6" strokeLinecap="round" aria-hidden="true">
                    <path d="M1 1l8 8M9 1L1 9" />
                  </svg>
                </button>
              </div>
              <div className="mt-2 flex items-center gap-2 pl-[34px]">
                <select
                  aria-label={copy.actionOf(i + 1)}
                  value={s.action ?? ""}
                  onChange={(e) => patch(i, { action: (e.target.value || null) as ActionKey | null })}
                  className="min-w-0 flex-1 cursor-pointer rounded-full bg-white px-3 py-1.5 text-[14px] ring-1 ring-ink/[0.08]"
                >
                  <option value="">{copy.anyAction}</option>
                  {ACTIONS.map((a) => (
                    <option key={a} value={a}>
                      {copy.actions[a]}
                    </option>
                  ))}
                </select>
                <button
                  type="button"
                  aria-pressed={s.gk}
                  aria-label={copy.keeperOf(i + 1)}
                  onClick={() => patch(i, { gk: !s.gk })}
                  className={`rounded-full px-3 py-1.5 text-[14px] font-semibold transition-colors ${
                    s.gk ? "bg-team text-white hover:bg-team-deep" : "bg-white ring-1 ring-ink/[0.08] hover:bg-chalk"
                  }`}
                >
                  {copy.keeper}
                </button>
              </div>
            </li>
          ))}
        </ol>

        <div className="mt-4 flex flex-col gap-1">
          {(["consecutive", "fromStart", "mirror"] as const).map((k) => (
            <label key={k} className="flex cursor-pointer items-start gap-3 rounded-[12px] px-2 py-1.5 transition-colors hover:bg-panel-deep">
              <input
                type="checkbox"
                checked={pattern[k]}
                onChange={(e) => onPattern({ ...pattern, [k]: e.target.checked })}
                className="mt-1 size-4 shrink-0 cursor-pointer accent-team"
              />
              <span>
                <span className="block text-[15px] font-semibold">{copy.options[k][0]}</span>
                <span className="block text-[13px] text-slate">{copy.options[k][1]}</span>
              </span>
            </label>
          ))}
        </div>
      </div>
    </div>
  );
}
