/**
 * ClubScatter — the 20 clubs on two axes, each as its crest.
 *
 * Renders: a white plot with a dashed line at each axis's league mean, every
 * club's crest at its point (its colour when there is no crest file) and the
 * published club on a blue ring; under it, what each axis is.
 * Props: `points`, `highlight` (abbreviation), axis names, `title`, and
 *        `pointLabel` for each crest's tooltip.
 * Data:  `model/vaep.json` -> `check.clubs` (WEB_DATA §10b).
 *
 * Static on purpose: a relation to see at once. The same figures follow as a
 * visually hidden table for a screen reader.
 */

export interface ClubPoint {
  abbr: string;
  name: string;
  color: string;
  crest: string | null;
  x: number;
  y: number;
}

const W = 100;
const H = 72;
const SIZE = 5;

export function ClubScatter({ points, highlight, title, xLabel, yLabel, pointLabel }: {
  points: ClubPoint[]; highlight: string; title: string; xLabel: string; yLabel: string; pointLabel: (p: ClubPoint) => string;
}) {
  const range = (v: number[]) => [Math.min(...v), Math.max(...v)] as const;
  const [x0, x1] = range(points.map((p) => p.x));
  const [y0, y1] = range(points.map((p) => p.y));
  const sx = (v: number) => 7 + (86 * (v - x0)) / (x1 - x0);
  const sy = (v: number) => H - 7 - ((H - 14) * (v - y0)) / (y1 - y0);
  const mean = (v: number[]) => v.reduce((s, x) => s + x, 0) / v.length;
  const mx = sx(mean(points.map((p) => p.x)));
  const my = sy(mean(points.map((p) => p.y)));
  // The published club last, so its ring is never under a neighbour.
  const ordered = [...points].sort((a, b) => Number(a.abbr === highlight) - Number(b.abbr === highlight));

  return (
    <figure>
      <svg viewBox={`0 0 ${W} ${H}`} className="block w-full rounded-row bg-white" role="img" aria-label={title}>
        <g stroke="var(--color-chalk)" strokeWidth="0.3" strokeDasharray="1 1">
          <line x1={mx} y1="3" x2={mx} y2={H - 3} />
          <line x1="3" y1={my} x2={W - 3} y2={my} />
        </g>
        {ordered.map((p) => {
          const own = p.abbr === highlight;
          const size = own ? SIZE * 1.15 : SIZE;
          return (
            <g key={p.abbr}>
              <title>{pointLabel(p)}</title>
              {own && <circle cx={sx(p.x)} cy={sy(p.y)} r={SIZE * 0.85} fill="#fff" stroke="var(--color-team)" strokeWidth="0.6" />}
              {p.crest
                ? <image href={p.crest} x={sx(p.x) - size / 2} y={sy(p.y) - size / 2} width={size} height={size} />
                : <circle cx={sx(p.x)} cy={sy(p.y)} r={size / 2.4} fill={p.color} />}
            </g>
          );
        })}
      </svg>
      <figcaption className="mt-2 flex flex-wrap justify-between gap-x-4 text-[12px] text-slate">
        <span>→ {xLabel}</span>
        <span>↑ {yLabel}</span>
      </figcaption>
      <ul className="sr-only">{points.map((p) => <li key={p.abbr}>{pointLabel(p)}</li>)}</ul>
    </figure>
  );
}
