/**
 * arrows.ts — the bent arrow shared by the summary charts: `PassFlows`
 * (zone -> zone) and the player map's pass groups. Geometry only, in SVG
 * units after `project()`; no colours, no React.
 *
 * The bend goes to the RIGHT of the direction of travel, so two arrows
 * between the same points in opposite directions come out as two separate
 * curves. The end is pulled back along the last tangent by `endGap`, so
 * several heads arriving at one point don't pile up.
 */

import type { Point } from "./pitch";

/** A drawn arrowhead: `length` along the arrow, `half` its half width. */
export interface HeadSize {
  length: number;
  half: number;
}

/**
 * An arrowhead as its own path, tip at `tip`, coming from `from`. A sharp
 * triangle; `base` is where the shaft must stop: a round-capped
 * line run up to the tip sticks out past it and blunts it, which is what an
 * SVG `<marker>` on a thick line does (30 Dec 2026). A head longer than half
 * its arrow shrinks to it.
 */
export function arrowHead(from: Point, tip: Point, { length, half }: HeadSize): { d: string; base: Point } {
  const dx = tip.x - from.x;
  const dy = tip.y - from.y;
  const len = Math.hypot(dx, dy) || 1;
  const k = Math.min(1, len / 2 / length);
  const [ux, uy, l, h] = [dx / len, dy / len, length * k, half * k];
  const at = (back: number, side: number) => `${(tip.x - ux * back - uy * side).toFixed(2)},${(tip.y - uy * back + ux * side).toFixed(2)}`;
  return {
    d: `M${at(0, 0)} L${at(l, h)} L${at(l, -h)} Z`,
    base: { x: tip.x - ux * l, y: tip.y - uy * l },
  };
}

export interface BentArrow {
  /** The SVG path: `M start Q control end`. */
  d: string;
  /** With `head`: the arrowhead's path; the shaft then stops at its base. */
  head: string | null;
  /** The curve at t, 0 to 1. */
  at: (t: number) => Point;
  /** The curve's point at t = 0.5: where a hover card points. */
  mid: Point;
}

export function bentArrow(
  a: Point,
  b: Point,
  { bend = 0.16, bendRange = [1.4, 5.5], endGap = 1.8, head }: { bend?: number; bendRange?: readonly [number, number]; endGap?: number; head?: HeadSize } = {},
): BentArrow {
  const dx = b.x - a.x;
  const dy = b.y - a.y;
  const len = Math.hypot(dx, dy) || 1;
  // Right-hand normal in SVG space (y down); reversing the direction flips it.
  const nx = -dy / len;
  const ny = dx / len;
  const k = Math.min(bendRange[1], Math.max(bendRange[0], len * bend));
  const c = { x: (a.x + b.x) / 2 + nx * k, y: (a.y + b.y) / 2 + ny * k };
  const tx = b.x - c.x;
  const ty = b.y - c.y;
  const tl = Math.hypot(tx, ty) || 1;
  const tip = { x: b.x - (tx / tl) * endGap, y: b.y - (ty / tl) * endGap };
  const drawn = head ? arrowHead(c, tip, head) : null;
  const end = drawn?.base ?? tip;
  const at = (t: number) => ({
    x: (1 - t) ** 2 * a.x + 2 * t * (1 - t) * c.x + t * t * end.x,
    y: (1 - t) ** 2 * a.y + 2 * t * (1 - t) * c.y + t * t * end.y,
  });
  const f = (v: number) => v.toFixed(2);
  return {
    d: `M${f(a.x)},${f(a.y)} Q${f(c.x)},${f(c.y)} ${f(end.x)},${f(end.y)}`,
    head: drawn?.d ?? null,
    at,
    mid: at(0.5),
  };
}
