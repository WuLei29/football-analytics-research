/**
 * XgStroke — a season's xG difference, match by match, as one marker stroke.
 *
 * Renders: an SVG with a chalk zero line and one round-capped stroke through
 * each match's xG for minus xG against, ending in a dot on the latest match:
 * green above zero, red below, with the area to zero in the same colour.
 * Straight segments, not a curve: there is nothing between two matches to
 * interpolate.
 * Props: `values` (oldest first), `title` for screen readers, `size`
 * ("wide" in the figures card, "lead" elsewhere, "thumb" in the index).
 * Data:  `overview.json` -> `matches[].xg_for - xg_against` (md/WEB_DATA.md
 *        §6). Not the `rolling` series: that starts at matchday 5, and early
 *        in a season it would be a stroke of two points.
 *
 * Nothing here moves; `XgStrokeReader` lays the cursor over the "wide" one, at
 * the points of `strokePoints`.
 */

import { useId } from "react";

import { divergingAreaPath } from "@/lib/viz/scale";

/*
 * Shaded like `Momentum` (1 Nov 2026, the author's review): the area between
 * the stroke and zero is filled, at Momentum's opacities. Green and red since 29
 * Dec 2026, not blue and red: those are Barça's colours (DESIGN.md). The stroke
 * went thinner at the same time (3.5 -> 2 on the lead), so the fill carries
 * the weight and the line only draws its edge.
 */
const SIZES = {
  lead: { w: 220, h: 64, stroke: 2, dot: 4 },
  wide: { w: 420, h: 96, stroke: 2.5, dot: 5 },
  thumb: { w: 112, h: 32, stroke: 1.5, dot: 2.75 },
} as const;

/** Where each match falls, in the drawing's units. */
export function strokePoints(values: number[], size: keyof typeof SIZES) {
  const { w, h, dot } = SIZES[size];
  // Symmetric around zero, never flatter than ±1 xG, so a quiet start does not
  // look like a wild one.
  const extent = Math.max(1, ...values.map((v) => Math.abs(v)));
  const pad = dot + 1;
  const points = values.map((v, i) => ({
    x: values.length === 1 ? w / 2 : pad + (i * (w - 2 * pad)) / (values.length - 1),
    y: h / 2 - (v / extent) * (h / 2 - pad),
  }));
  return { w, h, dot, points };
}

export function XgStroke({
  values,
  title,
  size = "lead",
  className = "",
}: {
  values: number[];
  title: string;
  size?: keyof typeof SIZES;
  className?: string;
}) {
  const { stroke } = SIZES[size];
  const { w, h, dot, points } = strokePoints(values, size);
  const ink = useId();
  if (values.length === 0) return null;

  const d = points.map((p, i) => `${i === 0 ? "M" : "L"}${p.x.toFixed(1)} ${p.y.toFixed(1)}`).join(" ");
  const last = values.length - 1;

  return (
    <svg viewBox={`0 0 ${w} ${h}`} width={w} height={h} role="img" className={`block h-auto max-w-full ${className}`}>
      <title>{title}</title>
      {/* One stroke, two inks: a gradient with a hard stop on the zero line. */}
      <linearGradient id={ink} gradientUnits="userSpaceOnUse" x1="0" y1="0" x2="0" y2={h}>
        <stop offset="0.5" stopColor="var(--color-good)" />
        <stop offset="0.5" stopColor="var(--color-rival)" />
      </linearGradient>
      <path d={divergingAreaPath(points, h / 2, 1)} fill="var(--color-good)" fillOpacity={0.28} />
      <path d={divergingAreaPath(points, h / 2, -1)} fill="var(--color-rival)" fillOpacity={0.22} />
      <line x1={0} y1={h / 2} x2={w} y2={h / 2} stroke="var(--color-chalk)" strokeWidth={1} />
      <path d={d} fill="none" stroke={`url(#${ink})`} strokeWidth={stroke} strokeLinecap="round" strokeLinejoin="round" />
      <circle cx={points[last].x} cy={points[last].y} r={dot} fill={values[last] >= 0 ? "var(--color-good)" : "var(--color-rival)"} />
    </svg>
  );
}
