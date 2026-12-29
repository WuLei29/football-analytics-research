/**
 * status.ts — "Datos hasta la jornada N · fecha" for a club's page.
 *
 * The club's own last match, not the league's: `manifest.json` says matchday
 * 23 as soon as one match of J23 is brought forward, while the club is on 17.
 * Before its first match, the league's figures are all there is.
 */

import type { Overview, SeasonRef } from "./types";

export function dataThrough(overview: Overview, season: SeasonRef): { matchday: number; date: string } {
  const last = overview.matches.at(-1);
  return last
    ? { matchday: Math.max(...overview.matches.map((m) => m.matchday)), date: last.date }
    : { matchday: season.last_matchday_loaded, date: season.through_match_date ?? overview.generated_at.slice(0, 10) };
}
