"use client";

/**
 * LeagueComparison — how much each La Liga club does what the board asks
 * (md/SEQUENCE_LAB.md §5).
 *
 * Renders: a switch (frequency, % with a shot, xG per play), Espanyol's
 * figure in words with its rank when a rank means something, and one bar per
 * club, sorted, with the league mean as a line through the bars.
 * Props: `clubs` (the file's), `results` (one per club, from `search`),
 *        `filters` for the denominator, `teamId`, `ownOnly` when a filter
 *        that only exists for the published club is on.
 * Data:  `league/{season}/plays.bin` + `.json`.
 *
 * When a rank is printed (measured 24 Dec 2026, 360 random patterns, split
 * halves of 2025/26, §5): how OFTEN a club does something describes the club
 * from about 25 plays on (0.7 to 0.9). How it ENDS barely does: under 0.35
 * below 500 plays. So the last two carry no rank until then, and say why.
 */

import { useState } from "react";

import { Crest } from "@/components/shell/Crest";
import { dec, EMPTY, pct } from "@/lib/format";
import { sequenceLab as copy } from "@/lib/labels";
import type { LabClub } from "@/lib/sequence-lab/file";
import { exposure, median, type ClubResult, type Filters } from "@/lib/sequence-lab/match";

const METRICS = ["frequency", "shot", "xg"] as const;
type Metric = (typeof METRICS)[number];

const RANK_MIN: Record<Metric, number> = { frequency: 25, shot: 500, xg: 500 };

const FORMAT: Record<Metric, (v: number) => string> = {
  frequency: (v) => dec(v, 2),
  shot: (v) => pct(v, 1),
  xg: (v) => dec(v, 3),
};

export function LeagueComparison({
  clubs,
  results,
  filters,
  teamId,
  ownOnly,
}: {
  clubs: LabClub[];
  results: ClubResult[];
  filters: Filters;
  teamId: number;
  ownOnly: boolean;
}) {
  const [metric, setMetric] = useState<Metric>("frequency");

  const value = (c: LabClub, r: ClubResult): number | null => {
    if (metric === "frequency") {
      const n = exposure(c, filters);
      return n ? r.plays / n : null;
    }
    if (!r.plays) return null;
    return metric === "shot" ? (100 * r.withShot) / r.plays : r.xg / r.plays;
  };

  const rows = clubs
    .map((club, i) => ({ club, v: value(club, results[i]) }))
    .sort((a, b) => (b.v ?? -1) - (a.v ?? -1) || a.club.name.localeCompare(b.club.name));
  const valid = rows.flatMap((r) => (r.v === null ? [] : [r.v]));
  const max = Math.max(...valid, 0) || 1;
  const mean = valid.length ? valid.reduce((a, b) => a + b, 0) / valid.length : 0;
  const mine = rows.find((r) => r.club.team_id === teamId);
  const ranked = median(results.map((r) => r.plays)) >= RANK_MIN[metric];
  const rank = mine && mine.v !== null ? valid.filter((v) => v > mine.v!).length + 1 : null;
  const unit =
    metric !== "frequency" ? copy.unit[metric] : filters.state ? copy.unit.state(copy.states[filters.state]) : copy.unit.match;

  return (
    <section aria-labelledby="lab-league" className="rounded-panel bg-panel p-6 sm:p-8 lg:p-10">
      <div className="grid grid-cols-1 gap-8 lg:grid-cols-[1fr_2.2fr] lg:gap-10">
        <div>
          <h2 id="lab-league" className="text-[22px] font-semibold tracking-[-0.02em]">
            {copy.league}
          </h2>
          <div role="group" aria-label={copy.metricLabel} className="mt-4 flex w-fit max-w-full flex-wrap gap-1 rounded-[22px] bg-panel-deep p-1">
            {METRICS.map((m) => (
              <button
                key={m}
                type="button"
                aria-pressed={m === metric}
                onClick={() => setMetric(m)}
                className={`rounded-full px-3.5 py-1.5 text-[14px] font-semibold whitespace-nowrap transition-colors ${
                  m === metric ? "bg-team text-white" : "hover:bg-chalk"
                }`}
              >
                {copy.metrics[m]}
              </button>
            ))}
          </div>

          {mine && (
            <div className="mt-6" aria-live="polite">
              <p className="text-[clamp(34px,3.6vw,56px)] leading-none font-light tracking-[-0.04em] text-team">
                {mine.v === null ? EMPTY : FORMAT[metric](mine.v)}
              </p>
              <p className="mt-2 max-w-[38ch] text-[15px]">{unit}</p>
              {ranked && rank !== null && <p className="mt-1 text-[18px] font-semibold">{copy.rank(rank, clubs.length)}</p>}
            </div>
          )}
          <p className="mt-2 text-[14px] text-slate">{copy.mean(FORMAT[metric](mean))}</p>
          {!ranked && <p className="mt-4 max-w-[42ch] text-[14px] text-slate">{metric === "frequency" ? copy.tooFew : copy.mostlyLuck}</p>}
          {ownOnly && <p className="mt-4 max-w-[42ch] text-[14px] text-slate">{copy.ownOnly}</p>}
        </div>

        <ol className="flex flex-col">
          {rows.map(({ club, v }) => {
            const on = club.team_id === teamId;
            return (
              <li
                key={club.team_id}
                className="grid grid-cols-[20px_minmax(0,92px)_minmax(0,1fr)_60px] items-center gap-x-2.5 sm:grid-cols-[20px_150px_minmax(0,1fr)_64px]"
              >
                <Crest crest={club.crest} color={club.color} abbr={club.abbr} size={18} />
                <span className={`truncate text-[14px] ${on ? "font-semibold text-team" : ""}`}>{club.name}</span>
                <span className="relative flex h-[26px] items-center">
                  <span
                    className={`h-[10px] rounded-full ${on ? "bg-team" : "bg-slate/40"}`}
                    style={{ width: v === null ? 0 : `${Math.max(1, (100 * v) / max)}%` }}
                  />
                  <span aria-hidden="true" className="absolute inset-y-0 w-px bg-ink/45" style={{ left: `${(100 * mean) / max}%` }} />
                </span>
                <span className={`text-right text-[14px] tabular-nums ${on ? "font-semibold text-team" : "text-slate"}`}>
                  {v === null ? <span aria-label={copy.noPlays}>{EMPTY}</span> : FORMAT[metric](v)}
                </span>
              </li>
            );
          })}
        </ol>
      </div>
    </section>
  );
}
