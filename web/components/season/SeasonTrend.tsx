"use client";

/**
 * SeasonTrend — screen 01's trend chart: xG created and xG conceded as two
 * lines on one axis, each match's difference as a bar under them, and a readout
 * of the match under the cursor.
 *
 * Renders: a key (green line, xG for; red dashed line, xG against; what the
 * area means), the chart from zero with a tick ladder and a matchday strip in HTML
 * at a real 12 px, and a readout card naming the selected match: opponent,
 * venue, score, its xG both ways and the mean at that point. The area between
 * the lines is green where the team creates more and red where it concedes
 * more, split where the lines cross. Under it, on the same matchdays, one bar
 * per match: xG for minus xG against, green above zero and red below.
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
 * season, which have no mean (the author, 29 Dec 2026, who asked for them
 * back). They have a strip of their own because a difference goes below zero
 * and the lines do not.
 *
 * Interaction: hover or tap a match column to read it; or Tab to the chart
 * and use ← → (Home / End) to walk the season. The latest match is selected
 * by default, so the readout is never empty and a phone needs no hover. The
 * readout is `aria-live`, so a screen reader hears each match as it moves.
 *
 * Green for and red against, as in the form strip above it and not the team's
 * blue: blue and red side by side are the colours of Espanyol's rival (the
 * author, 29 Dec 2026). The line against is dashed too, so the pair does not
 * depend on telling green from red.
 *
 * Until 29 Dec 2026 it drew the difference alone: the bars, their rolling mean
 * and an xG / xT switch. The author's review: nobody could tell what the area
 * was, and a difference hides whether a run is attack or defence. The plot
 * stretches to a fixed CSS height with non-scaling strokes, so it is tall
 * enough on a phone.
 */

import { useState, type KeyboardEvent } from "react";

import { dec, signed } from "@/lib/format";
import { matchList, season as copy } from "@/lib/labels";
import { betweenAreaPaths, linePath, rollingMean, symmetricTicks, zeroTicks } from "@/lib/viz/scale";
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
const H = 220;
const TOP = 12;
/** The strip of bars: its height and the room above its tallest one. */
const BH = 80;
const BAR_PAD = 6;
const FOR = "var(--color-good)";
const AGAINST = "var(--color-rival)";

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

  const { ticks, max, decimals } = zeroTicks(Math.max(...rollFor.map((v) => v ?? 0), ...rollAgainst.map((v) => v ?? 0)));
  const yAt = (v: number) => H - (v / max) * (H - TOP);
  const step = W / matches.length;
  const xAt = (i: number) => step * (i + 0.5);

  // The bars: each match on its own.
  const net = matches.map((m) => m.xgFor - m.xgAgainst);
  const bars = symmetricTicks(Math.max(...net.map(Math.abs)));
  const barY = (v: number) => BH / 2 - (v / bars.max) * (BH / 2 - BAR_PAD);
  const barW = Math.min(step * 0.36, 14);

  const points = matches.flatMap((_, i) => {
    const a = rollFor[i];
    const b = rollAgainst[i];
    return a === null || b === null ? [] : [{ x: xAt(i), a: yAt(a), b: yAt(b) }];
  });
  const area = betweenAreaPaths(points);

  const labelEvery = matches.length > 12 ? 5 : 1;
  const lastIndex = matches.length - 1;
  const pct = (v: number, of: number) => `${(v / of) * 100}%`;
  const sel = matches[selected];
  const selFor = rollFor[selected];
  const selAgainst = rollAgainst[selected];
  const mean = (get: (m: TrendRow) => number) => matches.reduce((s, m) => s + get(m), 0) / matches.length;

  // Hit columns: the whole height of each match, for pointer and tap.
  const hitColumns = (height: number) =>
    matches.map((_, i) => (
      <rect
        key={`hit-${i}`}
        x={xAt(i) - step / 2}
        y={0}
        width={step}
        height={height}
        fill="transparent"
        className="cursor-pointer"
        onMouseEnter={() => setSelected(i)}
        onClick={() => setSelected(i)}
      />
    ));

  const onKey = (e: KeyboardEvent) => {
    const next =
      e.key === "ArrowLeft" ? selected - 1 : e.key === "ArrowRight" ? selected + 1 : e.key === "Home" ? 0 : e.key === "End" ? lastIndex : null;
    if (next === null) return;
    e.preventDefault();
    setSelected(Math.max(0, Math.min(lastIndex, next)));
  };

  return (
    <div>
      <div className="flex flex-wrap items-center gap-x-5 gap-y-1 text-[14px] font-medium">
        {([[copy.trendFor, FOR], [copy.trendAgainst, AGAINST]] as const).map(([name, color]) => (
          <span key={name} className="flex items-center gap-2">
            <svg viewBox="0 0 20 4" width="20" height="4" aria-hidden="true">
              <line x1="2" y1="2" x2="18" y2="2" stroke={color} strokeWidth="3" strokeLinecap="round" strokeDasharray={color === AGAINST ? "3 5" : undefined} />
            </svg>
            {name}
          </span>
        ))}
      </div>
      <p className="mt-1.5 text-[13px] text-slate">{copy.trendLegend(byMatch ? null : window, team)}</p>

      <div
        tabIndex={0}
        role="group"
        aria-label={copy.trendChartLabel(matches.length)}
        onKeyDown={onKey}
        className="relative mt-5 rounded-row pl-9 outline-offset-4"
      >
        <div className="relative">
          {ticks.map((t) => (
            <span
              key={t}
              aria-hidden="true"
              className="absolute -left-9 w-6 -translate-y-1/2 text-right text-[12px] text-slate tabular-nums"
              style={{ top: pct(yAt(t), H) }}
            >
              {dec(t, decimals)}
            </span>
          ))}
          <svg viewBox={`0 0 ${W} ${H}`} preserveAspectRatio="none" className="block h-[200px] w-full lg:h-[230px]" aria-hidden="true">
            {ticks.map((t) => (
              <line key={t} x1={0} y1={yAt(t)} x2={W} y2={yAt(t)} stroke={t === 0 ? "var(--color-slate)" : "var(--color-chalk)"} strokeOpacity={0.7} strokeWidth={1} vectorEffect="non-scaling-stroke" />
            ))}
            {/* The selected match: a soft column behind the lines. */}
            <rect x={xAt(selected) - step / 2} y={0} width={step} height={H} fill="var(--color-spot)" />
            <path d={area.over} fill={FOR} fillOpacity={0.16} />
            <path d={area.under} fill={AGAINST} fillOpacity={0.16} />
            {(["b", "a"] as const).map((key) => (
              <path
                key={key}
                d={linePath(points.map((p) => ({ x: p.x, y: p[key] })))}
                fill="none"
                stroke={key === "a" ? FOR : AGAINST}
                strokeWidth={2.25}
                strokeDasharray={key === "b" ? "5 5" : undefined}
                strokeLinecap="round"
                strokeLinejoin="round"
                vectorEffect="non-scaling-stroke"
              />
            ))}
            {/* The selected match on both lines: zero-length round caps, which
                stay circles when the plot stretches. */}
            {selFor !== null && selAgainst !== null && (
              [[selAgainst, AGAINST], [selFor, FOR]] as const
            ).map(([v, color]) => (
              <line key={color} x1={xAt(selected)} y1={yAt(v)} x2={xAt(selected)} y2={yAt(v)} stroke={color} strokeWidth={9} strokeLinecap="round" vectorEffect="non-scaling-stroke" />
            ))}
            {hitColumns(H)}
          </svg>
        </div>

        <p className="mt-4 mb-1 text-[13px] text-slate">{copy.trendBars}</p>
        <div className="relative">
          {/* Zero and the two ends: 80 px have no room for more. */}
          {[bars.max, 0, -bars.max].map((t) => (
            <span
              key={t}
              aria-hidden="true"
              className="absolute -left-9 w-6 -translate-y-1/2 text-right text-[12px] text-slate tabular-nums"
              style={{ top: pct(barY(t), BH) }}
            >
              {t === 0 ? dec(0, bars.decimals) : signed(t, bars.decimals)}
            </span>
          ))}
          <svg viewBox={`0 0 ${W} ${BH}`} preserveAspectRatio="none" className="block h-[80px] w-full" aria-hidden="true">
            <rect x={xAt(selected) - step / 2} y={0} width={step} height={BH} fill="var(--color-spot)" />
            {net.map((v, i) => (
              <rect
                key={i}
                x={xAt(i) - barW / 2}
                y={Math.min(barY(v), BH / 2)}
                width={barW}
                height={Math.max(Math.abs(barY(v) - BH / 2), 0.5)}
                fill={v >= 0 ? FOR : AGAINST}
                fillOpacity={i === selected ? 1 : 0.6}
              />
            ))}
            <line x1={0} y1={BH / 2} x2={W} y2={BH / 2} stroke="var(--color-slate)" strokeOpacity={0.7} strokeWidth={1} vectorEffect="non-scaling-stroke" />
            {hitColumns(BH)}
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
      <div aria-live="polite" className="mt-5 grid gap-4 rounded-row bg-spot px-5 py-4 sm:grid-cols-[1.2fr_1.1fr_1.1fr]">
        <div>
          <p className="text-[13px] text-spot-text">{copy.trendMatchday(sel.matchday)}</p>
          <p className="text-[17px] font-semibold">
            {sel.opponent}{" "}
            <span className="font-normal text-spot-text">
              {sel.isHome ? matchList.homeShort : matchList.awayShort}
            </span>{" "}
            · <span className="whitespace-nowrap">{sel.goalsFor}–{sel.goalsAgainst}</span>{" "}
            <span className="text-[14px] font-medium text-spot-text">{copy.resultWord[sel.result]}</span>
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
      <p className="mt-2 text-[13px] text-slate">{copy.trendHint}</p>
    </div>
  );
}
