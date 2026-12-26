/**
 * match.ts — the sequence lab's search: which plays contain the pattern
 * drawn on the board (md/SEQUENCE_LAB.md §2-§4). Pure functions, no strings.
 *
 * A zone set is a 30-bit mask over `gold.pitch_zones`, bit = strip * 5 +
 * channel (0-based, right flank first). The board's coarser grids are unions
 * of those zones, so every grid searches the same way.
 */

import type { LabClub, LeaguePlays } from "./file";

/** What a step can ask for. Only what Opta records (plus the site's carries). */
export const ACTIONS = ["pass", "long", "cross", "through", "switch", "pull_back", "carry", "take_on", "shot", "regain"] as const;
export type ActionKey = (typeof ACTIONS)[number];

const KIND: Partial<Record<ActionKey, number>> = { pass: 0, carry: 1, take_on: 2, shot: 3, regain: 4 };
const TAG: Partial<Record<ActionKey, number>> = { long: 1, cross: 2, through: 4, switch: 8, pull_back: 16 };

export interface Step {
  zones: number;
  action: ActionKey | null;
  /** The goalkeeper does it. */
  gk: boolean;
}

export interface Pattern {
  steps: Step[];
  /** No other pass, take-on or shot between two steps. */
  consecutive: boolean;
  /** Step 1 is how the play begins. */
  fromStart: boolean;
  /** Also match the pattern mirrored left to right. */
  mirror: boolean;
}

export const CONTAINS = ["cross", "long", "through", "switch", "pull_back", "box"] as const;
export const ENDINGS = ["goal", "shot", "corner_won", "foul_won", "loss"] as const;
const LOSSES = new Set(["turnover", "ball_out", "offside", "foul_committed", "corner_conceded", "keeper_collected"]);

export interface Filters {
  types: string[];
  phases: string[];
  endings: string[];
  contains: string[];
  /** Third the play begins in, "1".."3". */
  thirds: string[];
  venue: "" | "home" | "away";
  state: "" | "losing" | "drawing" | "winning";
}

/** Opponent box: strip 6, channels 2-4, exactly the penalty area. */
const BOX = (1 << 26) | (1 << 27) | (1 << 28);
const NO_END = 31;

/** Passes, take-ons and shots separate two steps; carries and regains do not. */
const breaks = (kind: number) => kind === 0 || kind === 2 || kind === 3;

function fits(p: LeaguePlays, j: number, s: Step): boolean {
  const b = p.start[j];
  if (((s.zones >>> (b & 31)) & 1) === 0) return false;
  if (s.gk && (b & 32) === 0) return false;
  if (s.action === null) return true;
  const kind = p.end[j] >> 5;
  const tag = TAG[s.action];
  return tag === undefined ? kind === KIND[s.action] : kind === 0 && (p.tags[j] & tag) !== 0;
}

export function matchesSteps(p: LeaguePlays, i: number, steps: Step[], consecutive: boolean, fromStart: boolean): boolean {
  const last = p.offset[i + 1];

  /** Can steps k.. be found from action `from` on? */
  function find(k: number, from: number): boolean {
    if (k === steps.length) return true;
    const step = steps[k];
    const near = k === 0 ? fromStart : consecutive;
    for (let j = from; j < last; j++) {
      if (fits(p, j, step)) {
        if (find(k + 1, j + 1)) return true;
        // Without the switch the earliest fit is as good as any later one.
        if (!consecutive) return false;
      }
      if (near && breaks(p.end[j] >> 5)) return false;
    }
    // Where the ball ended counts for a last step that names no action.
    if (k !== steps.length - 1 || step.action !== null || step.gk || last === p.offset[i]) return false;
    const end = p.end[last - 1] & 31;
    return end !== NO_END && ((step.zones >>> end) & 1) === 1;
  }

  return find(0, p.offset[i]);
}

export function mirrorZones(zones: number): number {
  let out = 0;
  for (let z = 0; z < 30; z++) if ((zones >>> z) & 1) out |= 1 << (z - (z % 5) + 4 - (z % 5));
  return out;
}

const mask = (names: string[], picked: string[]) => picked.reduce((m, k) => (names.includes(k) ? m | (1 << names.indexOf(k)) : m), 0);

export interface ClubResult {
  plays: number;
  withShot: number;
  goals: number;
  /** Sum of `xg_play`; divide by `plays`. */
  xg: number;
}

export interface SearchResult {
  /** Row numbers in the .bin, ascending. */
  rows: number[];
  clubs: ClubResult[];
}

export function search(p: LeaguePlays, pattern: Pattern, f: Filters): SearchResult {
  const { meta } = p;
  const variants = [pattern.steps];
  if (pattern.mirror) variants.push(pattern.steps.map((s) => ({ ...s, zones: mirrorZones(s.zones) })));

  const types = mask(meta.types, f.types);
  const phases = mask(meta.phases, f.phases);
  const tags = f.contains.reduce((m, k) => m | (TAG[k as ActionKey] ?? 0), 0);
  const box = f.contains.includes("box");
  const thirds = f.thirds.reduce((m, t) => m | (1 << (Number(t) - 1)), 0);
  const home = f.venue === "" ? -1 : f.venue === "home" ? 1 : 0;
  const state = f.state === "" ? -1 : meta.states.indexOf(f.state);
  const outcomes = meta.outcomes.map((o) => (f.endings.includes("loss") && LOSSES.has(o)) || f.endings.includes(o));
  const [goal, shot] = [f.endings.includes("goal"), f.endings.includes("shot")];

  const rows: number[] = [];
  const clubs: ClubResult[] = meta.clubs.map(() => ({ plays: 0, withShot: 0, goals: 0, xg: 0 }));

  for (let i = 0; i < p.n; i++) {
    if (types && !((types >> p.type[i]) & 1)) continue;
    if (phases && !(phases & p.phases[i])) continue;
    if (home >= 0 && (p.flags[i] & 1) !== home) continue;
    if (state >= 0 && p.flags[i] >> 1 !== state) continue;
    // By what the play produced, not by its last event: a goal play can be
    // logged as ending in a rebound's outcome.
    if (f.endings.length && !(goal && p.goals[i] > 0) && !(shot && p.shots[i] > 0) && !(outcomes[p.outcome[i]] && p.shots[i] === 0)) continue;
    const [a, b] = [p.offset[i], p.offset[i + 1]];
    if (thirds && (a === b || !((thirds >> Math.floor((p.start[a] & 31) / 10)) & 1))) continue;
    if (tags || box) {
      let seen = 0;
      let inBox = false;
      for (let j = a; j < b; j++) {
        seen |= p.tags[j];
        inBox ||= ((BOX >>> (p.start[j] & 31)) & 1) === 1 || ((p.end[j] & 31) !== NO_END && ((BOX >>> (p.end[j] & 31)) & 1) === 1);
      }
      if ((seen & tags) !== tags || (box && !inBox)) continue;
    }
    if (pattern.steps.length && !variants.some((v) => matchesSteps(p, i, v, pattern.consecutive, pattern.fromStart))) continue;

    rows.push(i);
    const c = clubs[p.club[i]];
    c.plays++;
    c.withShot += p.shots[i] > 0 ? 1 : 0;
    c.goals += p.goals[i];
    c.xg += p.xg[i];
  }
  return { rows, clubs };
}

/**
 * Matches at the chosen venue, or minutes / 90 in the chosen scoreline: a
 * club that is often ahead would otherwise seem to do everything more.
 */
export function exposure(club: LabClub, f: Pick<Filters, "venue" | "state">): number {
  if (!f.state) {
    return (f.venue !== "away" ? club.matches_home : 0) + (f.venue !== "home" ? club.matches_away : 0);
  }
  const venues = f.venue ? [f.venue] : ["home", "away"];
  return venues.reduce((s, v) => s + (club.minutes[`${v}_${f.state}`] ?? 0), 0) / 90;
}

export const median = (values: number[]): number => {
  const v = [...values].sort((a, b) => a - b);
  const m = v.length >> 1;
  return v.length % 2 ? v[m] : (v[m - 1] + v[m]) / 2;
};
