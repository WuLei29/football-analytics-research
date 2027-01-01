/**
 * trust.ts — how much a player's figure on a metric deserves to be read
 * (md/ANALYTICS_REVIEW_2026.md §2, the author's rule of 31 Dec 2026).
 *
 *   noisy   under 0.3: luck separates the players more than skill does. The
 *           figure stays, with no level and no bar ("Muy variable").
 *   loose   0.3 to 0.5: still more luck than skill. It has a level, pulled harder
 *           toward the mean (`level.ts`), and its name says "Orientativo".
 *   solid   0.5 or more.
 *
 * The scores are `reliability.ts`, generated from a complete season and used
 * for every season.
 */

import { RELIABILITY } from "./reliability";

export type Trust = "noisy" | "loose" | "solid";

const NOISY_UNDER = 0.3;
const LOOSE_UNDER = 0.5;

/** RB and LB share one sheet and one score. */
export const sheetOf = (role: string) => (role === "RB" || role === "LB" ? "FB" : role);

/** For a metric the role is ranked on; null for one it only shows. */
export function trustOf(role: string, metric: string): Trust | null {
  const sheet = RELIABILITY[sheetOf(role)];
  if (!sheet) throw new Error(`role "${role}" has no reliability: run python -m src.export.player_reliability --write`);
  const score = sheet[metric];
  if (score === undefined) return null;
  return score < NOISY_UNDER ? "noisy" : score < LOOSE_UNDER ? "loose" : "solid";
}

/**
 * Metrics that repeat, but that the club explains as much as the player: among
 * centre backs 68% of what separates their pass completion is the club, among
 * midfielders 55% (2025/26).
 */
const OF_THE_CLUB: Record<string, string[]> = { pass_completion_rate: ["CB", "MID"] };

export const dependsOnClub = (role: string, metric: string): boolean =>
  OF_THE_CLUB[metric]?.includes(role) ?? false;
