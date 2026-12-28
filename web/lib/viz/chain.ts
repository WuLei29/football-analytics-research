/**
 * chain.ts — what happens BETWEEN two actions of a drawn chain.
 *
 * Opta logs actions, not the ball: a tackle that sends it loose and the
 * recovery four seconds later are two points with nothing between them. The
 * chain pitch joins such points with a faint line, and the hover card says how
 * far they are (28 Dec 2026, md/WEB_DATA.md §7.3).
 */

import type { SequenceAction } from "@/components/viz/SequenceDetail";

/** Shorter jumps are the feed's own rounding of where two actions met. */
const MIN_GAP_M = 3;

/**
 * Successful actions that leave the ball at a team-mate's or the player's own
 * feet. A jump after one is a movement Opta did not log; after anything else
 * (a tackle, a block, a clearance, a failed pass) the ball was loose.
 */
const CONTROLLED = new Set(["pass", "carry", "take_on", "ball_recovery", "keeper_pick_up", "claim", "referee_drop_ball"]);

export interface ChainGap {
  from: { x: number; y: number };
  metres: number;
  loose: boolean;
}

/** The unlogged stretch that ends where action `i` starts, or null. */
export function gapBefore(actions: SequenceAction[], i: number): ChainGap | null {
  const prev = actions[i - 1];
  const next = actions[i];
  // A saved shot is drawn to the goal line, but the ball never got there, so
  // the rebound has no known start.
  if (!prev || !next || prev.type === "attempt_saved") return null;
  const from = { x: prev.end_x ?? prev.x, y: prev.end_y ?? prev.y };
  const metres = Math.hypot(next.x - from.x, next.y - from.y);
  if (metres < MIN_GAP_M) return null;
  return { from, metres, loose: !(prev.outcome === "success" && CONTROLLED.has(prev.type)) };
}
