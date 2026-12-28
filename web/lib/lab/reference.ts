/**
 * reference.ts — who a lab sample is ranked against (md/DATA_LAB.md §9.5).
 *
 * Two yardsticks, one rule each:
 *   a PLACE ("7.º") compares over the sample's own stretch: the same
 *     matchdays, or the same venue, for every club. Six matches against
 *     another club's season land first or last far too often (measured over
 *     2025/26: a top-3 or bottom-3 place 47% of the time, where 30% is fair);
 *   a CHART draws the clubs, their mean and their range over the whole
 *     season (`leagueOf`), the steadier picture of what each club is.
 *
 * Hand-picked matches have no stretch the other clubs can share, so they are
 * ranked against the whole season, as is the whole season itself. Only a
 * shorter stretch or one venue needs the match-by-match files
 * (`league/{season}/lab-matches.json`, `vaep-matches.json`; WEB_DATA §10c).
 */

import {
  RANK_KEYS, type LabColumns, type LabLeagueMatches, type LabRankTotals, type TeamVaep, type VaepLeagueMatches, type VaepPlayTypes,
} from "@/lib/data/types";

import { leagueOf, resolveSample, seasonLabel, selectionMatches, type Lab, type SampleSpec, type Venue } from "./data";
import type { PeerClub } from "./metrics";
import type { VaepPeer } from "./vaep";

export interface Stretch {
  /** The seasons to read, oldest first. */
  seasons: string[];
  /** Season -> its matchdays; null = all of them. */
  matchdays: Map<string, Set<number>> | null;
  venue: Venue;
  /** Beside a place, where space is short: "J12-J17", "en casa"; "" for whole seasons. */
  label: string;
  /** Inside a sentence: "en J12-J17", "en casa", "con toda la temporada". */
  phrase: string;
}

export interface Reference {
  status: "ready" | "loading" | "failed";
  /** Every club over the stretch, the lab's own included; empty until ready. */
  clubs: PeerClub[];
  vaep: VaepPeer[];
  /** Clubs in the ranking, the sample in its club's place. */
  of: number;
  label: string;
  phrase: string;
}

export interface LeagueFiles {
  lab: LabLeagueMatches;
  vaep: VaepLeagueMatches;
}

/** [1,2,3,5] -> "J1-J3, J5". */
function ranges(matchdays: Iterable<number>): string {
  const out: [number, number][] = [];
  for (const md of [...matchdays].sort((a, b) => a - b)) {
    const last = out.at(-1);
    if (last && md === last[1] + 1) last[1] = md;
    else out.push([md, md]);
  }
  return out.map(([a, b]) => (a === b ? `J${a}` : `J${a}-J${b}`)).join(", ");
}

const VENUE: Record<Venue, string> = { all: "", home: "en casa", away: "fuera" };

/** The stretch of the season a sample covers, before its venue is applied. */
export function stretchOf(lab: Lab, spec: SampleSpec): Stretch {
  const everywhere = resolveSample(lab, { ...spec, venue: "all" });
  const whole = spec.preset === "all" || spec.preset === "custom"
    || everywhere.length === selectionMatches(lab, spec.seasons).length;
  if (whole) {
    const all = spec.seasons.length === 1 ? "con toda la temporada" : "con todas esas temporadas";
    return { seasons: spec.seasons, matchdays: null, venue: spec.venue, label: VENUE[spec.venue], phrase: VENUE[spec.venue] || all };
  }
  const matchdays = new Map<string, Set<number>>();
  for (const m of everywhere) matchdays.set(m.season, (matchdays.get(m.season) ?? new Set()).add(m.md));
  const several = matchdays.size > 1;
  const parts = [...matchdays].map(([slug, mds]) => (several ? `${ranges(mds)} de ${seasonLabel(slug)}` : ranges(mds)));
  const at = (what: string) => [what, VENUE[spec.venue]].filter(Boolean).join(" ");
  return {
    seasons: [...matchdays.keys()], matchdays, venue: spec.venue,
    label: at(several ? "su tramo" : parts[0] ?? ""), phrase: `en ${at(parts.join(" y "))}`,
  };
}

export const isWhole = (s: Stretch) => s.matchdays === null && s.venue === "all";

const plus = (a: unknown, b: unknown): unknown =>
  Array.isArray(a) ? a.map((v, i) => plus(v, (b as unknown[])[i])) : (a as number) + (b as number);

/** The sum of the given rows of every column, in the shape of the columns. */
function sumRows(columns: LabColumns, rows: number[]): unknown {
  if (Array.isArray(columns)) return rows.map((i) => columns[i]).reduce(plus);
  return Object.fromEntries(Object.entries(columns).map(([k, c]) => [k, sumRows(c, rows)]));
}

/** Club abbreviation -> its rows of one season's file inside the stretch. */
function rowsOf(file: LabLeagueMatches | VaepLeagueMatches, season: string, s: Stretch): Map<string, number[]> {
  const wanted = s.matchdays?.get(season);
  const out = new Map<string, number[]>();
  file.club.forEach((c, i) => {
    if (wanted && !wanted.has(file.matchday[i])) return;
    if (s.venue !== "all" && (file.home[i] === 1) !== (s.venue === "home")) return;
    const abbr = file.clubs[c];
    out.set(abbr, [...(out.get(abbr) ?? []), i]);
  });
  return out;
}

/** Adds each club's part of every season of the stretch. */
function gather<T>(s: Stretch, part: (season: string) => Map<string, T>): [string, T][] {
  const out = new Map<string, T>();
  for (const season of s.seasons)
    for (const [abbr, t] of part(season)) {
      const seen = out.get(abbr);
      out.set(abbr, seen === undefined ? t : (addTree(seen, t) as T));
    }
  return [...out];
}

const addTree = (a: unknown, b: unknown): unknown =>
  typeof a === "number" || Array.isArray(a)
    ? plus(a, b)
    : Object.fromEntries(Object.entries(a as object).map(([k, v]) => [k, addTree(v, (b as Record<string, unknown>)[k])]));

/** Every club of the seasons over all its matches: no file needed. */
export function wholeReference(lab: Lab, vaep: TeamVaep, s: Stretch): Reference {
  const clubs = leagueOf(lab, s.seasons).clubs;
  const value = gather(s, (season) => new Map(vaep.seasons[season].league.map(({ abbr, matches, f, a, loss, types }) => [abbr, { matches, f, a, loss, types }])));
  return {
    status: "ready", clubs, vaep: value.map(([abbr, t]) => ({ abbr, ...t })), of: clubs.length, label: s.label, phrase: s.phrase,
  };
}

/** Every club over the sample's stretch, summed from the match-by-match files. */
export function stretchReference(s: Stretch, files: Record<string, LeagueFiles>): Reference {
  const mapped = <T>(rows: Map<string, number[]>, sum: (rows: number[]) => T) => new Map([...rows].map(([abbr, r]) => [abbr, sum(r)]));
  const clubs = gather(s, (season) => {
    const { lab } = files[season];
    return mapped(rowsOf(lab, season, s), (r) => sumRows(lab.t, r) as LabRankTotals);
  }).map(([abbr, t]) => ({ abbr, t }));
  const vaep = gather(s, (season) => {
    const { vaep: v } = files[season];
    return mapped(rowsOf(v, season, s), (r) => ({
      matches: r.length, f: sumRows(v.f, r) as number[], a: sumRows(v.a, r) as number[], loss: sumRows(v.loss, r) as number[],
      types: sumRows(v.types, r) as VaepPlayTypes,
    }));
  }).map(([abbr, t]) => ({ abbr, ...t }));
  return { status: "ready", clubs, vaep, of: clubs.length, label: s.label, phrase: s.phrase };
}

export const pendingReference = (s: Stretch, status: "loading" | "failed"): Reference =>
  ({ status, clubs: [], vaep: [], of: 0, label: s.label, phrase: s.phrase });

// ─── the files ──────────────────────────────────────────────────────────────

/** One promise per season for the whole visit. */
const seasonFiles = new Map<string, Promise<LeagueFiles>>();

async function read<T>(url: string): Promise<T> {
  const r = await fetch(url);
  if (!r.ok) throw new Error(`${url}: ${r.status}`);
  return r.json() as Promise<T>;
}

export function loadLeagueMatches(season: string): Promise<LeagueFiles> {
  let pending = seasonFiles.get(season);
  if (!pending) {
    pending = Promise.all([
      read<LabLeagueMatches>(`/data/league/${season}/lab-matches.json`),
      read<VaepLeagueMatches>(`/data/league/${season}/vaep-matches.json`),
    ]).then(([lab, vaep]) => {
      const missing = [...RANK_KEYS, "st"].filter((k) => !(k in lab.t));
      if (missing.length) throw new Error(`lab-matches.json ${season}: falta ${missing.join(", ")}`);
      return { lab, vaep };
    });
    // A failed fetch is not cached: the next selection retries it.
    pending.catch(() => seasonFiles.delete(season));
    seasonFiles.set(season, pending);
  }
  return pending;
}
