/**
 * MatchTotals — the twenty stat rows of screen 02.
 *
 * Renders: a grid of rows (one column on a phone, two from md). Each row is [home value] [label] [away value] over a 6px round-capped
 * chalk track holding two strokes that meet: the home share from the left,
 * the away share from the right, in team blue for the published club and
 * rival red for the opponent.
 * The crosses print completed/attempted and split the bar by completed; the two
 * rows with a definition of their own open it from the name.
 * Props: `totals` (the twenty rows in the export order) and `teamSide`, so
 * the published club is the blue one.
 * Data:  `matches/{match_id}.json` -> `totals[]` (md/WEB_DATA.md §7.2), from
 *        both rows of `gold.team_match_stats` and, for open-play VAEP and
 *        crosses into the box, `silver.events`.
 *
 * The share is computed here, not exported: `home / (home + away)` is a
 * rendering decision about a bar, not a number about the match. A row where
 * both sides are 0 (red cards, usually) draws an empty track: "neither", not
 * "one each".
 *
 * Pizarra (24 Oct 2026): the handoff's mono label, bold display figures and
 * one-colour bar became 14px slate labels, light figures and a two-ink bar,
 * so the opponent's share is drawn and not only implied by the gap. Which
 * side is which is said once, by the two names beside the panel's heading,
 * rather than by an abbreviation row. The rows share out the height of the pass
 * network beside them (1 Jan 2027).
 */

import { dec, num, orEmpty } from "@/lib/format";
import { label, matchTotalDefs, matchTotalLabels } from "@/lib/labels";
import type { MatchTotal } from "@/lib/data/types";
import { DefinedTerm } from "@/components/viz/DefinedTerm";

/**
 * Decimal places of the rows that always print them ("50.0%", not "50%"): the
 * two shares to one, xT and VAEP to two. The rest are counts, or xG to two.
 */
const PLACES: Record<string, 1 | 2> = {
  xt_created: 2,
  vaep_open_play: 2,
  possession_pct: 1,
  pass_completion_pct: 1,
};

/** Values that are counts print as integers; the rest keep their decimals. */
function print(key: string, value: number | null): string {
  const unit = key.endsWith("_pct") ? "%" : "";
  return orEmpty(value, (v) => (Number.isInteger(v) && !PLACES[key] ? num(v) : dec(v, PLACES[key] ?? 2)) + unit);
}

function Figure({ total, side }: { total: MatchTotal; side: "home" | "away" }) {
  const of = side === "home" ? total.home_of : total.away_of;
  return (
    <span className="text-[20px] leading-none font-light tracking-[-0.02em] tabular-nums">
      {print(total.key, total[side])}
      {of !== undefined && <span className="text-[14px] text-slate">/{num(of)}</span>}
    </span>
  );
}

export function MatchTotals({
  totals,
  teamSide,
}: {
  totals: MatchTotal[];
  teamSide: "home" | "away";
}) {
  const ink = (side: "home" | "away") => (side === teamSide ? "var(--color-team)" : "var(--color-rival)");

  return (
    <>
      <div className="grid flex-1 content-between gap-x-10 gap-y-4 md:grid-cols-2">
        {totals.map((total) => {
          // Clamped: a VAEP sum can fall below zero, a share of a bar cannot.
          const home = Math.max(0, total.home ?? 0);
          const away = Math.max(0, total.away ?? 0);
          const sum = home + away;
          const homeShare = sum > 0 ? (home / sum) * 100 : 0;
          const awayShare = sum > 0 ? 100 - homeShare : 0;

          return (
            <div key={total.key}>
              <div className="flex items-baseline justify-between gap-3">
                <Figure total={total} side="home" />
                <span className="flex-1 text-center text-[14px] text-slate">
                  {matchTotalDefs[total.key] ? (
                    <DefinedTerm centred label={label(matchTotalLabels, total.key)}>{matchTotalDefs[total.key]}</DefinedTerm>
                  ) : (
                    label(matchTotalLabels, total.key)
                  )}
                </span>
                <Figure total={total} side="away" />
              </div>

              {/* Two round-capped strokes on one chalk track, meeting at
                  the split with a small gap so they read as two. */}
              <div className="mt-2 flex h-1.5 gap-[3px] rounded-full bg-chalk" aria-hidden="true">
                {homeShare > 0 && (
                  <div className="h-full rounded-full" style={{ width: `${homeShare}%`, background: ink("home") }} />
                )}
                {awayShare > 0 && (
                  <div className="h-full flex-1 rounded-full" style={{ background: ink("away") }} />
                )}
              </div>
            </div>
          );
        })}
      </div>
    </>
  );
}
