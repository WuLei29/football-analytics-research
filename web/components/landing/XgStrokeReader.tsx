"use client";

/**
 * XgStrokeReader — the landing's xG stroke with a cursor that names each match.
 *
 * Renders: `XgStroke` at its "wide" size; over it a slate hairline and a dot on
 *          the match being read; under it one line: matchday, opponent and venue,
 *          the score, the xG both ways and the difference.
 * Props:   `matches`, oldest first; `title`, the drawing in words.
 * Data:    `overview.json` -> `matches[]` (md/WEB_DATA.md §6).
 *
 * Interaction as the season's trend (`season/SeasonTrend`): hover or tap, or Tab
 * and the arrow keys. It rests on the latest match, so the line is never empty
 * and nothing jumps (the author, 1 Jan 2027, WEB_REVIEW_VF V3).
 */

import { useState, type KeyboardEvent } from "react";

import type { OverviewMatch } from "@/lib/data/types";
import { dec, signed } from "@/lib/format";
import { landing, matchList, season } from "@/lib/labels";

import { strokePoints, XgStroke } from "./XgStroke";

export type StrokeMatch = Pick<
  OverviewMatch, "matchday" | "opponent_short_name" | "is_home" | "goals_for" | "goals_against" | "result" | "xg_for" | "xg_against"
>;

export function XgStrokeReader({ matches, title }: { matches: StrokeMatch[]; title: string }) {
  const last = matches.length - 1;
  const [selected, setSelected] = useState(last);
  if (matches.length === 0) return null;

  const values = matches.map((m) => m.xg_for - m.xg_against);
  const { w, h, dot, points } = strokePoints(values, "wide");
  const m = matches[selected];
  const at = points[selected];
  const ink = values[selected] >= 0 ? "var(--color-good)" : "var(--color-rival)";
  const edge = (i: number) => (i <= 0 ? 0 : i > last ? w : (points[i - 1].x + points[i].x) / 2);

  const onKey = (e: KeyboardEvent) => {
    const next = { ArrowLeft: selected - 1, ArrowRight: selected + 1, Home: 0, End: last }[e.key];
    if (next === undefined) return;
    e.preventDefault();
    setSelected(Math.max(0, Math.min(last, next)));
  };

  return (
    <>
      <div
        tabIndex={0}
        role="group"
        aria-label={`${title} ${landing.trendKeys}`}
        onKeyDown={onKey}
        onMouseLeave={() => setSelected(last)}
        className="relative rounded-row outline-offset-4"
      >
        <XgStroke size="wide" className="w-full" values={values} title={title} />
        <svg viewBox={`0 0 ${w} ${h}`} className="absolute inset-0 size-full" aria-hidden="true">
          <line x1={at.x} y1={0} x2={at.x} y2={h} stroke="var(--color-slate)" strokeOpacity={0.5} strokeWidth={1} />
          <circle cx={at.x} cy={at.y} r={dot} fill={ink} stroke="var(--color-white)" strokeWidth={1.5} />
          {matches.map((x, i) => (
            <rect key={x.matchday} x={edge(i)} y={0} width={edge(i + 1) - edge(i)} height={h} fill="transparent" className="cursor-pointer"
              onMouseEnter={() => setSelected(i)} onClick={() => setSelected(i)} />
          ))}
        </svg>
      </div>
      <p aria-live="polite" className="mt-2 flex flex-wrap items-baseline justify-between gap-x-4 text-[14px] tabular-nums">
        <span>
          <span className="text-slate">{matchList.matchdayShort(m.matchday)}</span>{" "}
          <span className="font-semibold">{m.opponent_short_name}</span>{" "}
          <span className="text-slate">{m.is_home ? matchList.homeShort : matchList.awayShort}</span>{" "}
          · {m.goals_for}–{m.goals_against} <span className="sr-only">{season.resultWord[m.result]}</span>
        </span>
        <span>
          <span className="text-slate">xG</span> {dec(m.xg_for, 2)}–{dec(m.xg_against, 2)}{" "}
          <span className={`font-semibold ${values[selected] >= 0 ? "text-good" : "text-bad"}`}>{signed(values[selected], 2)}</span>
        </span>
      </p>
    </>
  );
}
