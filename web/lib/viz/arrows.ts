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

export interface BentArrow {
  /** The SVG path: `M start Q control end`. */
  d: string;
  /** The curve's point at t = 0.5: where a hover card points. */
  mid: Point;
}

export function bentArrow(
  a: Point,
  b: Point,
  { bend = 0.16, bendRange = [1.4, 5.5], endGap = 1.8 }: { bend?: number; bendRange?: readonly [number, number]; endGap?: number } = {},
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
  const end = { x: b.x - (tx / tl) * endGap, y: b.y - (ty / tl) * endGap };
  const f = (v: number) => v.toFixed(2);
  return {
    d: `M${f(a.x)},${f(a.y)} Q${f(c.x)},${f(c.y)} ${f(end.x)},${f(end.y)}`,
    mid: { x: 0.25 * a.x + 0.5 * c.x + 0.25 * end.x, y: 0.25 * a.y + 0.5 * c.y + 0.25 * end.y },
  };
}
