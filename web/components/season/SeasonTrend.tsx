"use client";

/**
 * SeasonTrend — screen 01's trend chart: xG created and xG conceded as two
 * lines over each match's difference as a bar, and a readout of the match under
 * the cursor.
 *
 * Renders: a key, one plot with one xG axis and one zero line (bars, green above
 * zero and red below; over them the green line, xG for, and the red dashed
 * one, xG against), a matchday strip in HTML at a real 12 px, and a readout
 * card naming the selected match: opponent, venue, score, its xG both ways and
 * the mean at that point.
 * Props: `matches` — the ones to draw, in season order; `window` — the rolling
 *        window (5); `team` — the club's name, for the key.
 * Data:  `overview.json` -> `matches[]` (md/WEB_DATA.md §6), from
 *        `gold.team_match_stats`. The means are taken here because the match
 *        filter decides which matches they run over: a coach's first mean must
 *        not hold the previous coach's matches.
 *
 * Under `MIN_FOR_MEAN` matches a mean of 5 would leave a stub of two or three
 * points, so the lines join the matches themselves and the key says so.
 *
 * The bars are what the mean hides: single matches, and the first four of the
 * season, which have no mean. From 29 Dec 2026 they had a strip of their own
 * under the lines; the author asked for one chart again on 1 Jan 2027
 * (WEB_REVIEW_VF V8). The area between the lines went with the strip: the bars
 * say the same and both together hid the lines.
 *
 * The plot takes the height its parent leaves (the card ends level with the
 * league table), never under 220px; strokes do not scale.
 *
 * Interaction: hover or tap a match column to read it; or Tab to the chart
 * and use ← → (Home / End) to walk the season. The latest match is selected
 * by default, so the readout is never empty and a phone needs no hover. The
 * readout is `aria-live`, so a screen reader hears each match as it moves.
 *
 * Green for and red against, as in the form strip above it and not the team's
 * blue: blue beside red is Barça's pair (the author, 29 Dec 2026).
 */

import { useState, type KeyboardEvent } from "react";

import { dec, signed } from "@/lib/format";
import { matchList, season as copy } from "@/lib/labels";
import { linePath, rollingMean, spanTicks } from "@/lib/viz/scale";
import type { OverviewMatch } from "@/lib/data/types";

export interface TrendRow {
  matchday: number;
  opponent: string;
  isHome: boolean;
  goalsFor: number;
  goalsAgainst: number;
  result: OverviewMatch["result"];
  xgFor: number;
  xgAgainst: number;
}

/** Fewer matches than this are drawn one by one, not as a mean. */
const MIN_FOR_MEAN = 10;

const W = 600;
const H = 300;
const FOR = "var(--color-good)";
const AGAINST = "var(--color-rival)";
/** The bars' opacity: the lines read over them. */
const BAR = 0.32;

/** Two values and their difference: "1.37 – 0.92 (+0.45)". */
function Pair({ a, b }: { a: number; b: number }) {
  return (
    <p className="text-[17px] tabular-nums">
      <span className="font-semibold text-good">{dec(a, 2)}</span> – <span className="font-semibold text-bad">{dec(b, 2)}</span>{" "}
      <span className="text-spot-text">({signed(a - b, 2)})</span>
    </p>
  );
}

export function SeasonTrend({ matches, window, team }: { matches: TrendRow[]; window: number; team: string }) {
  const [selected, setSelected] = useState(matches.length - 1);

  if (matches.length === 0) return <p className="text-[15px] text-slate">{copy.formEmpty}</p>;

  const byMatch = matches.length < MIN_FOR_MEAN;
  const series = (get: (m: TrendRow) => number) => {
    const values = matches.map(get);
    return byMatch ? values : rollingMean(values, window);
  };
  const rollFor = series((m) => m.xgFor);
  const rollAgainst = series((m) => m.xgAgainst);

  const net = matches.map((m) => m.xgFor - m.xgAgainst);

  const drawn = [...rollFor, ...rollAgainst, ...net].map((v) => v ?? 0);
  const { ticks, decimals } = spanTicks(Math.min(0, ...drawn), Math.max(0, ...drawn));
  const [low, high] = [ticks[0], ticks[ticks.length - 1]];
  const yAt = (v: number) => ((high - v) / (high - low)) * H;
  const step = W / matches.length;
  const xAt = (i: number) => step * (i + 0.5);
  const barW = Math.min(step * 0.5, 20);

  const line = (values: (number | null)[]) => linePath(values.flatMap((v, i) => (v === null ? [] : [{ x: xAt(i), y: yAt(v) }])));

  const labelEvery = matches.length > 12 ? 5 : 1;
  const lastIndex = matches.length - 1;
  const pct = (v: number, of: number) => `${(v / of) * 100}%`;
  const sel = matches[selected];
  const selFor = rollFor[selected];
  const selAgainst = rollAgainst[selected];
  const mean = (get: (m: TrendRow) => number) => matches.reduce((s, m) => s + get(m), 0) / matches.length;

  const onKey = (e: KeyboardEvent) => {
    const next =
      e.key === "ArrowLeft" ? selected - 1 : e.key === "ArrowRight" ? selected + 1 : e.key === "Home" ? 0 : e.key === "End" ? lastIndex : null;
    if (next === null) return;
    e.preventDefault();
    setSelected(Math.max(0, Math.min(lastIndex, next)));
  };

  return (
    <div className="flex flex-1 flex-col">
      <div className="flex flex-wrap items-center gap-x-5 gap-y-1 text-[14px] font-medium">
        {([[copy.trendFor, FOR], [copy.trendAgainst, AGAINST]] as const).map(([name, color]) => (
          <span key={name} className="flex items-center gap-2">
            <svg viewBox="0 0 20 4" width="20" height="4" aria-hidden="true">
              <line x1="2" y1="2" x2="18" y2="2" stroke={color} strokeWidth="3" strokeLinecap="round" strokeDasharray={color === AGAINST ? "3 5" : undefined} />
            </svg>
            {name}
          </span>
        ))}
        <span className="flex items-center gap-2">
          <svg viewBox="0 0 16 14" width="16" height="14" aria-hidden="true">
            <rect x="1" y="1" width="6" height="8" fill={FOR} fillOpacity={BAR} />
            <rect x="9" y="6" width="6" height="7" fill={AGAINST} fillOpacity={BAR} />
          </svg>
          {copy.trendBarsKey}
        </span>
      </div>
      <p className="mt-1.5 text-[13px] text-slate">{copy.trendLegend(byMatch ? null : window, team)}</p>

      <div
        tabIndex={0}
        role="group"
        aria-label={copy.trendChartLabel(matches.length)}
        onKeyDown={onKey}
        className="relative mt-4 flex min-h-[220px] flex-1 rounded-row pl-9 outline-offset-4"
      >
        <div className="relative flex-1">
          {ticks.map((t) => (
            <span
              key={t}
              aria-hidden="true"
              className="absolute -left-9 w-7 -translate-y-1/2 text-right text-[12px] text-slate tabular-nums"
              style={{ top: pct(yAt(t), H) }}
            >
              {t < 0 ? signed(t, decimals) : dec(t, decimals)}
            </span>
          ))}
          <svg viewBox={`0 0 ${W} ${H}`} preserveAspectRatio="none" className="absolute inset-0 size-full" aria-hidden="true">
            {/* The selected match: a soft column behind everything. */}
            <rect x={xAt(selected) - step / 2} y={0} width={step} height={H} fill="var(--color-spot)" />
            {ticks.map((t) => (
              <line key={t} x1={0} y1={yAt(t)} x2={W} y2={yAt(t)} stroke={t === 0 ? "var(--color-slate)" : "var(--color-chalk)"} strokeOpacity={0.7} strokeWidth={1} vectorEffect="non-scaling-stroke" />
            ))}
            {net.map((v, i) => (
              <rect
                key={i}
                x={xAt(i) - barW / 2}
                y={Math.min(yAt(v), yAt(0))}
                width={barW}
                height={Math.max(Math.abs(yAt(v) - yAt(0)), 1)}
                fill={v >= 0 ? FOR : AGAINST}
                fillOpacity={i === selected ? 0.75 : BAR}
              />
            ))}
            {([[rollAgainst, AGAINST], [rollFor, FOR]] as const).map(([values, color]) => (
              <path
                key={color}
                d={line(values)}
                fill="none"
                stroke={color}
                strokeWidth={2.5}
                strokeDasharray={color === AGAINST ? "5 5" : undefined}
                strokeLinecap="round"
                strokeLinejoin="round"
                vectorEffect="non-scaling-stroke"
              />
            ))}
            {/* The selected match on both lines: zero-length round caps, which
                stay circles when the plot stretches. */}
            {([[selAgainst, AGAINST], [selFor, FOR]] as const).map(([v, color]) => v !== null && (
              <line key={color} x1={xAt(selected)} y1={yAt(v)} x2={xAt(selected)} y2={yAt(v)} stroke={color} strokeWidth={9} strokeLinecap="round" vectorEffect="non-scaling-stroke" />
            ))}
            {matches.map((_, i) => (
              <rect
                key={`hit-${i}`}
                x={xAt(i) - step / 2}
                y={0}
                width={step}
                height={H}
                fill="transparent"
                className="cursor-pointer"
                onMouseEnter={() => setSelected(i)}
                onClick={() => setSelected(i)}
              />
            ))}
          </svg>
        </div>
      </div>
      <div className="relative mt-2 ml-9 h-[18px] text-[12px] text-slate tabular-nums" aria-hidden="true">
        <span className="absolute -left-9 w-6 text-right">{copy.trendMatchdayShort}</span>
        {matches.map((m, i) =>
          i % labelEvery === 0 || i === lastIndex ? (
            <span
              key={i}
              className={`absolute -translate-x-1/2 ${i === selected ? "font-semibold text-team" : ""}`}
              style={{ left: pct(xAt(i), W) }}
            >
              {m.matchday}
            </span>
          ) : null,
        )}
      </div>

      {/* The readout: the selected match, in words and figures. */}
      <div aria-live="polite" className="mt-4 grid gap-x-4 gap-y-3 rounded-row bg-spot px-5 py-3 sm:grid-cols-[1.4fr_1.1fr_1.1fr]">
        <div>
          {/* The result goes up here so the longest club still fits on one line:
              a second one would move the page under the cursor. */}
          <p className="text-[13px] text-spot-text">{copy.trendMatchday(sel.matchday)} · {copy.resultWord[sel.result]}</p>
          <p className="text-[17px] font-semibold">
            {sel.opponent}{" "}
            <span className="font-normal text-spot-text">
              {sel.isHome ? matchList.homeShort : matchList.awayShort}
            </span>{" "}
            · <span className="whitespace-nowrap">{sel.goalsFor}–{sel.goalsAgainst}</span>
          </p>
        </div>
        <div>
          <p className="text-[13px] text-spot-text">{copy.trendForAgainst}</p>
          <Pair a={sel.xgFor} b={sel.xgAgainst} />
        </div>
        <div>
          <p className="text-[13px] text-spot-text">{byMatch ? copy.trendMean : copy.trendRolling(window)}</p>
          {byMatch ? (
            <Pair a={mean((m) => m.xgFor)} b={mean((m) => m.xgAgainst)} />
          ) : selFor === null || selAgainst === null ? (
            <p className="text-[14px] text-spot-text">{copy.trendRollingNone(window)}</p>
          ) : (
            <Pair a={selFor} b={selAgainst} />
          )}
        </div>
      </div>
    </div>
  );
}
