/**
 * board.ts — the blackboard's grids, its presets and the URL it lives in
 * (md/SEQUENCE_LAB.md §1, §2). No JSX; words come from `lib/labels.ts`.
 */

import { ZONE_X_BOUNDARIES as X, ZONE_Y_BOUNDARIES as Y } from "@/lib/viz/pitch";

import { ACTIONS, CONTAINS, ENDINGS, type ActionKey, type Filters, type Pattern, type Step } from "./match";

export type GridSize = 3 | 9 | 30;
export const GRIDS: GridSize[] = [3, 9, 30];

export interface Cell {
  key: string;
  /** Position in the grid: along the pitch, across it (0 = right flank). */
  col: number;
  row: number;
  mask: number;
  x0: number;
  x1: number;
  y0: number;
  y1: number;
}

/** Channel groups across: whole width; wide, centre + half-spaces, wide; the five. */
const ROWS: Record<GridSize, number[][]> = {
  3: [[0, 1, 2, 3, 4]],
  9: [[0], [1, 2, 3], [4]],
  30: [[0], [1], [2], [3], [4]],
};

function buildCells(grid: GridSize): Cell[] {
  const cols = grid === 30 ? [[0], [1], [2], [3], [4], [5]] : [[0, 1], [2, 3], [4, 5]];
  return cols.flatMap((strips, col) =>
    ROWS[grid].map((channels, row) => ({
      key: `${col}-${row}`,
      col,
      row,
      mask: strips.reduce((m, s) => channels.reduce((k, c) => k | (1 << (s * 5 + c)), m), 0),
      x0: X[strips[0]],
      x1: X[strips[strips.length - 1] + 1],
      y0: Y[channels[0]],
      y1: Y[channels[channels.length - 1] + 1],
    })),
  );
}

export const CELLS: Record<GridSize, Cell[]> = { 3: buildCells(3), 9: buildCells(9), 30: buildCells(30) };

/** The cells of a grid a zone set touches. */
export const cellsOf = (grid: GridSize, zones: number) => CELLS[grid].filter((c) => (c.mask & zones) !== 0);

/** A step on another grid: whole cells of it, so what is drawn is what is searched. */
export const snap = (grid: GridSize, zones: number) => cellsOf(grid, zones).reduce((m, c) => m | c.mask, 0);

/** Area centroid of a zone set, in metres: where a step's number sits. */
export function centroid(zones: number): { x: number; y: number } {
  let [area, sx, sy] = [0, 0, 0];
  for (const c of CELLS[30]) {
    if (!(c.mask & zones)) continue;
    const a = (c.x1 - c.x0) * (c.y1 - c.y0);
    area += a;
    sx += (a * (c.x0 + c.x1)) / 2;
    sy += (a * (c.y0 + c.y1)) / 2;
  }
  return area ? { x: sx / area, y: sy / area } : { x: 52.5, y: 34 };
}

export const MAX_STEPS = 5;

export const NO_FILTERS: Filters = { types: [], phases: [], endings: [], contains: [], thirds: [], venue: "", state: "" };
export const NO_PATTERN: Pattern = { steps: [], consecutive: false, fromStart: false, mirror: false };

const nine = (...at: [number, number][]) =>
  CELLS[9].reduce((m, c) => (at.some(([col, row]) => c.col === col && c.row === row) ? m | c.mask : m), 0);
const step = (zones: number, action: ActionKey | null = null, gk = false): Step => ({ zones, action, gk });

export type PresetKey = "keeper" | "wing" | "regain";

/** The examples the page offers; it opens on the first. */
export const PRESETS: Record<PresetKey, Pattern> = {
  // The lay-off is drawn, not a category (author, 24 Dec 2026): the very next
  // pass after the long ball, wherever it lands ahead of our own third.
  keeper: { ...NO_PATTERN, consecutive: true, steps: [step(nine([0, 1]), "long", true), step(nine([1, 1], [2, 1]), "pass")] },
  wing: { ...NO_PATTERN, mirror: true, steps: [step(nine([0, 0])), step(nine([1, 0])), step(nine([2, 0]), "cross")] },
  regain: { ...NO_PATTERN, steps: [step(nine([2, 0], [2, 1], [2, 2]), "regain"), step(nine([2, 1]), "shot")] },
};

/* ------------------------------------------------------------------ URL -- */

export interface LabState {
  season: string;
  grid: GridSize;
  pattern: Pattern;
  filters: Filters;
  /** Player ids, all of them in the play; the published club only. */
  players: number[];
  /** match_ids; the published club only. */
  matches: number[];
}

export function toQuery(s: LabState): string {
  const q = new URLSearchParams();
  const { pattern: p, filters: f } = s;
  q.set("temporada", s.season);
  q.set("campo", String(s.grid));
  q.set("pasos", p.steps.map((k) => `${k.zones.toString(36)}.${k.action ?? ""}${k.gk ? ".p" : ""}`).join("_"));
  const flags = (p.consecutive ? "c" : "") + (p.fromStart ? "i" : "") + (p.mirror ? "b" : "");
  const put = (k: string, v: string) => v && q.set(k, v);
  put("orden", flags);
  put("tipo", f.types.join("."));
  put("fase", f.phases.join("."));
  put("final", f.endings.join("."));
  put("con", f.contains.join("."));
  put("tercio", f.thirds.join("."));
  put("sede", f.venue);
  put("marcador", f.state);
  put("jugadores", s.players.join("."));
  put("partidos", s.matches.join("."));
  return q.toString();
}

/** Anything unknown is dropped: a link must open, whoever edited it. */
export function fromQuery(query: string, seasons: string[], fallback: LabState): LabState {
  const q = new URLSearchParams(query);
  if (!q.has("pasos")) return fallback;
  const list = (k: string) => (q.get(k) ?? "").split(".").filter(Boolean);
  const known = (k: string, all: readonly string[]) => list(k).filter((v) => all.includes(v));
  const ids = (k: string) => list(k).map(Number).filter(Number.isInteger);
  const grid = GRIDS.find((g) => String(g) === q.get("campo")) ?? 9;
  const steps = (q.get("pasos") ?? "").split("_").slice(0, MAX_STEPS).flatMap((raw): Step[] => {
    const [zones, action, gk] = raw.split(".");
    const m = snap(grid, parseInt(zones, 36) || 0);
    return m ? [step(m, ACTIONS.find((a) => a === action) ?? null, gk === "p")] : [];
  });
  const flags = q.get("orden") ?? "";
  return {
    season: seasons.find((s) => s === q.get("temporada")) ?? fallback.season,
    grid,
    pattern: { steps, consecutive: flags.includes("c"), fromStart: flags.includes("i"), mirror: flags.includes("b") },
    filters: {
      types: list("tipo"),
      phases: list("fase"),
      endings: known("final", ENDINGS),
      contains: known("con", CONTAINS),
      thirds: known("tercio", ["1", "2", "3"]),
      venue: (known("sede", ["home", "away"])[0] ?? "") as Filters["venue"],
      state: (known("marcador", ["losing", "drawing", "winning"])[0] ?? "") as Filters["state"],
    },
    players: ids("jugadores"),
    matches: ids("partidos"),
  };
}
