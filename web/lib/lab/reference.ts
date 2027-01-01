/**
 * reference.ts — who a lab sample is compared with (md/DATA_LAB.md §9.7).
 *
 * The mean is that of every club, the Espanyol included. The reader chooses
 * over which matches (`Against`): the whole season, the default, or the same
 * matchdays as the sample. The venue is not a choice: a
 * sample at home is always read against home matches, because playing at home
 * alone moves half the metrics by a zone (measured, §9.7).
 *
 * Hand-picked matches have no matchdays the other clubs can share, so they
 * are always read against the whole season. The clubs a CHART draws (`leagueOf`)
 * are always over the whole season.
 *
 * Only one venue or the same matchdays need the match-by-match files
 * (`league/{season}/lab-matches.json`, `vaep-matches.json`; WEB_DATA §10c).
 */

import {
  RANK_KEYS, STATE_RANK_KEYS, VENUE_KEYS, type LabColumns, type LabLeagueMatches, type LabRankTotals, type TeamVaep, type VaepLeagueMatches, type VaepPlayTypes,
} from "@/lib/data/types";

import { leagueOf, resolveSample, seasonLabel, selectionMatches, type Lab, type SampleSpec, type Venue } from "./data";
import type { PeerClub } from "./metrics";
import type { VaepPeer } from "./vaep";

/** The whole season, or the sample's own matchdays. */
export type Against = "season" | "same";

export interface Stretch {
  /** The seasons to read, oldest first. */
  seasons: string[];
  /** Season -> its matchdays; null = all of them. */
  matchdays: Map<string, Set<number>> | null;
  venue: Venue;
  /** After "la media de los clubes en": "toda la temporada". */
  phrase: string;
}

export interface Reference {
  status: "ready" | "loading" | "failed";
  /** Every club over the stretch, the lab's own included; empty until ready. */
  clubs: PeerClub[];
  vaep: VaepPeer[];
  phrase: string;
}

export interface LeagueFiles {
  lab: LabLeagueMatches;
  vaep: VaepLeagueMatches;
}

/** [1,2,3,5] -> "J1-J3, J5". */
export function ranges(matchdays: Iterable<number>): string {
  const out: [number, number][] = [];
  for (const md of [...matchdays].sort((a, b) => a - b)) {
    const last = out.at(-1);
    if (last && md === last[1] + 1) last[1] = md;
    else out.push([md, md]);
  }
  return out.map(([a, b]) => (a === b ? `J${a}` : `J${a}-J${b}`)).join(", ");
}

/** The seasons a sample has matches in and, when it is a run of matchdays, which. */
function matchdaysOf(lab: Lab, spec: SampleSpec): Map<string, Set<number>> {
  const out = new Map<string, Set<number>>();
  for (const m of resolveSample(lab, { ...spec, venue: "all" })) out.set(m.season, (out.get(m.season) ?? new Set()).add(m.md));
  return out;
}

/** Whether "the same matchdays" is another comparison than the whole season. */
export function hasOwnMatchdays(lab: Lab, spec: SampleSpec): boolean {
  return spec.preset !== "all" && spec.preset !== "custom"
    && resolveSample(lab, { ...spec, venue: "all" }).length < selectionMatches(lab, spec.seasons).length;
}

/** The matches of every club a sample is compared with. */
export function stretchOf(lab: Lab, spec: SampleSpec, against: Against): Stretch {
  const played = matchdaysOf(lab, spec);
  const seasons = played.size ? [...played.keys()] : spec.seasons;
  const at = spec.venue === "all" ? "" : spec.venue === "home" ? "en casa" : "fuera";
  if (against === "season" || !hasOwnMatchdays(lab, spec)) {
    const whole = seasons.length > 1 ? "las dos temporadas completas" : "toda la temporada";
    const phrase = at ? `los partidos ${at} de ${whole}` : whole;
    return { seasons, matchdays: null, venue: spec.venue, phrase };
  }
  const days = [...played].map(([slug, mds]) => (seasons.length > 1 ? `${ranges(mds)} de ${seasonLabel(slug)}` : ranges(mds))).join(" y ");
  return {
    seasons, matchdays: played, venue: spec.venue,
    phrase: at ? `los partidos ${at} de las mismas jornadas (${days})` : `las mismas jornadas (${days})`,
  };
}

export const isWhole = (s: Stretch) => s.matchdays === null && s.venue === "all";

const plus = (a: unknown, b: unknown): unknown =>
  Array.isArray(a) ? a.map((v, i) => plus(v, (b as unknown[])[i])) : (a as number) + (b as number);

/** The sum of the given rows of every column, in the shape of the columns. */
export function sumRows(columns: LabColumns, rows: number[]): unknown {
  if (Array.isArray(columns)) return rows.map((i) => columns[i]).reduce(plus);
  return Object.fromEntries(Object.entries(columns).map(([k, c]) => [k, sumRows(c, rows)]));
}

/** Points and xGD by venue: the file has them match by match, not split. */
export function venueSums(file: LabLeagueMatches, rows: number[]): Pick<LabRankTotals, (typeof VENUE_KEYS)[number]> {
  const t = file.t as Record<"pts" | "xg" | "xga", number[]>;
  const at = (home: number, of: (i: number) => number) => rows.reduce((s, i) => (file.home[i] === home ? s + of(i) : s), 0);
  const side = (home: number) => [at(home, () => 1), at(home, (i) => t.pts[i]), at(home, (i) => t.xg[i] - t.xga[i])];
  const [[homeM, homePts, homeXgd], [awayM, awayPts, awayXgd]] = [side(1), side(0)];
  return { homeM, homePts, homeXgd, awayM, awayPts, awayXgd };
}

/** Club abbreviation -> its rows of one season's file inside the stretch. */
export function rowsOf(file: LabLeagueMatches | VaepLeagueMatches, season: string, s: Stretch): Map<string, number[]> {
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
  const value = gather(s, (season) => new Map(vaep.seasons[season].league.map(({ abbr, matches, f, fn, loss, f3, types }) => [abbr, { matches, f, fn, loss, f3, types }])));
  return {
    status: "ready", clubs, vaep: value.map(([abbr, t]) => ({ abbr, ...t })), phrase: s.phrase,
  };
}

/** Every club over the sample's stretch, summed from the match-by-match files. */
export function stretchReference(s: Stretch, files: Record<string, LeagueFiles>): Reference {
  const mapped = <T>(rows: Map<string, number[]>, sum: (rows: number[]) => T) => new Map([...rows].map(([abbr, r]) => [abbr, sum(r)]));
  const clubs = gather(s, (season) => {
    const { lab } = files[season];
    return mapped(rowsOf(lab, season, s), (r) => ({ ...sumRows(lab.t, r) as LabRankTotals, ...venueSums(lab, r) }));
  }).map(([abbr, t]) => ({ abbr, t }));
  const vaep = gather(s, (season) => {
    const { vaep: v } = files[season];
    return mapped(rowsOf(v, season, s), (r) => ({
      matches: r.length, f: sumRows(v.f, r) as number[], fn: sumRows(v.fn, r) as number[], loss: sumRows(v.loss, r) as number[],
      f3: sumRows(v.f3, r) as number,
      types: sumRows(v.types, r) as VaepPlayTypes,
    }));
  }).map(([abbr, t]) => ({ abbr, ...t }));
  return { status: "ready", clubs, vaep, phrase: s.phrase };
}

export const pendingReference = (s: Stretch, status: "loading" | "failed"): Reference =>
  ({ status, clubs: [], vaep: [], phrase: s.phrase });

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
      const st = lab.t.st as { [key: string]: object } | undefined;
      const missing = [
        ...RANK_KEYS.filter((k) => !(k in lab.t)),
        ...STATE_RANK_KEYS.filter((k) => !st || !Object.values(st).every((s) => k in s)).map((k) => `st.${k}`),
      ];
      if (missing.length) throw new Error(`lab-matches.json ${season}: falta ${missing.join(", ")}`);
      return { lab, vaep };
    });
    // A failed fetch is not cached: the next selection retries it.
    pending.catch(() => seasonFiles.delete(season));
    seasonFiles.set(season, pending);
  }
  return pending;
}
