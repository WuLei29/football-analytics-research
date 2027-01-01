/**
 * level.ts — how far a player's figure is from the mean of the players of their
 * position, in one of five levels (the author's decision of 1 Jan 2027,
 * WEB_REVIEW_VF D3): Élite, Alto, En la media, Bajo, Muy bajo.
 *
 * The clubs' rule (`lib/lab/zones.ts`) on players:
 *
 *   distance = z × w / √w̄      w = m / (m + k)     k = M × (1 − r) / r
 *
 * `z` is the distance to the peers' mean in standard deviations, positive =
 * better, from the export (`versus`). `m` is the player's minutes, `r` the
 * metric's reliability and `M` the minutes of a season it was measured on
 * (`reliability.ts`): few minutes, or a metric that swings by chance, pull the
 * figure toward the mean. `w̄` is the same weight at the peers' mean minutes: it
 * takes the luck out of the spread `z` was divided by, which holds both.
 *
 * The levels start at the clubs' distances. All of La Liga, 2025/26 and 2026/27:
 * 7 and 5% Élite, 17 and 16% Alto, 48 and 56% En la media, 25 and 21% Bajo, 3 and
 * 2% Muy bajo.
 */

import { bandOf, type ZoneReading } from "@/lib/lab/zones";
import type { PercentileMetric } from "@/lib/data/types";

import { RELIABILITY, RELIABILITY_MINUTES } from "./reliability";
import { sheetOf, trustOf } from "./trust";

/** From `band` -2 to 2. */
export const LEVELS = ["Muy bajo", "Bajo", "En la media", "Alto", "Élite"] as const;

export const levelLabel = (r: ZoneReading): string => LEVELS[r.band + 2];

/**
 * Null when there is nobody to compare with: a player under the minutes gate, a
 * rate under its floor, a metric the role only shows. A metric that is mostly luck
 * is `noisy` whatever the figure.
 */
export function levelOf(role: string, key: string, m: PercentileMetric | undefined, minutes: number): ZoneReading | null {
  const noisy = trustOf(role, key) === "noisy";
  const base = { value: m?.value ?? 0, mean: m?.versus?.mean ?? 0, better: m?.higher_is_better === false ? "down" : "up", noisy, middle: null } as const;
  if (noisy) return { ...base, distance: 0, band: 0 };
  if (!m?.versus) return null;
  const sheet = sheetOf(role);
  const r = RELIABILITY[sheet][key];
  if (r === undefined) throw new Error(`"${key}" (${sheet}) has no reliability: run python -m src.export.player_reliability --write`);
  const k = (RELIABILITY_MINUTES[sheet] * (1 - r)) / r;
  const weight = (min: number) => min / (min + k);
  const distance = (m.versus.z * weight(minutes)) / Math.sqrt(weight(m.versus.minutes));
  return { ...base, distance, band: bandOf(distance) };
}
