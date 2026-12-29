/**
 * Thumbs — the small real drawings in the landing's index rows.
 *
 * Renders: `ShotsThumb` (the latest match's Espanyol shots on a chalk pitch),
 * `CompareThumb` (four tracks of a lab comparison) and `FigureThumb` (one
 * number with its unit, for the player row).
 * Props: the rows straight from the match file; the figure and its words.
 * Data:  `matches/{match_id}.json` -> `shots[]` (md/WEB_DATA.md §7);
 *        `labTeaser`; `overview.json` -> `leaders` for the figure.
 *
 * The pitch composes on `<Pitch>`, as every chart on the site does, with
 * its markings in `--color-chalk` so it sits quietly on a panel. At 112 px a
 * shot keeps only its position and whether it was a goal; size by xG would be
 * noise at this scale. `ownGoals` are the rival's, that count for Espanyol.
 */

import { project } from "@/lib/viz/pitch";

import { OwnGoalMark } from "@/components/viz/OwnGoalMark";
import { Pitch } from "@/components/viz/Pitch";

const W = "w-[76px] sm:w-[112px]";

export function ShotsThumb({
  shots,
  ownGoals,
  title,
}: {
  shots: { x: number; y: number; outcome: string }[];
  ownGoals: { x: number; y: number }[];
  title: string;
}) {
  return (
    <div className={W}>
      <Pitch title={title} lineColor="var(--color-chalk)">
        {shots.map((s, i) => {
          const p = project("horizontal", s.x, s.y);
          const goal = s.outcome === "goal";
          return (
            <circle
              key={i}
              cx={p.x}
              cy={p.y}
              r={goal ? 3 : 2.2}
              fill={goal ? "var(--color-team)" : "none"}
              stroke="var(--color-team)"
              strokeWidth={0.9}
            />
          );
        })}
        {ownGoals.map((g, i) => {
          const p = project("horizontal", g.x, g.y);
          return <OwnGoalMark key={`own-${i}`} x={p.x} y={p.y} r={3} ink="var(--color-rival)" />;
        })}
      </Pitch>
    </div>
  );
}

/** Two samples on a few tracks: a real comparison of the lab, without its figures. */
export function CompareThumb({ rows, title }: { rows: { a: number; b: number }[]; title: string }) {
  return (
    <svg viewBox="0 0 112 60" role="img" className={`block h-auto ${W}`}>
      <title>{title}</title>
      {rows.map((r, i) => {
        const y = 8 + i * 14.6;
        const x = (v: number) => 6 + v;
        return (
          <g key={i}>
            <line x1={6} x2={106} y1={y} y2={y} stroke="var(--color-chalk)" strokeWidth={3} strokeLinecap="round" />
            <circle cx={x(r.b)} cy={y} r={4} fill="var(--color-sample-b)" />
            <circle cx={x(r.a)} cy={y} r={4} fill="var(--color-team)" />
          </g>
        );
      })}
    </svg>
  );
}

export function FigureThumb({ value, unit, name }: { value: string; unit: string; name: string }) {
  return (
    <span className="flex w-[76px] flex-col items-end text-right sm:w-[112px]">
      <span className="text-[26px] leading-none font-light tracking-[-0.03em] sm:text-[30px]">{value}</span>
      <span className="mt-1 text-[12px] leading-tight text-slate">
        {unit} · {name}
      </span>
    </span>
  );
}
