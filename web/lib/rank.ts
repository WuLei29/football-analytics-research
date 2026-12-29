/**
 * rank.ts — what a place in the league is worth in colour: the first 30% of
 * the clubs green, the last 30% red, amber between (6 / 8 / 6 of 20). One rule
 * for the KPI chips, the team profile and the lab.
 */
export type RankTier = "good" | "fair" | "bad";

export function rankTier(rank: number, of: number): RankTier {
  return rank <= 0.3 * of ? "good" : rank > 0.7 * of ? "bad" : "fair";
}
