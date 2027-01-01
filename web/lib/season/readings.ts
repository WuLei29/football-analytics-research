/**
 * readings.ts — how far each figure of screen 01 is from the league's mean, over
 * the whole season or the matches chosen in its filter.
 *
 * Two sources. What the lab also prints (`LAB_KEY`, and the metrics of the two
 * cards) is formed from the lab's sums with the lab's formulas, so a figure has one
 * label on both pages. The rest comes from `filter.json`, with a reliability of its
 * own (`reliability.ts`).
 *
 * The lab's league file is 190 KB compressed; the page needs the club's rows and
 * the mean of each metric. `seasonLab` cuts those out at build time (11 KB), so
 * the filter still asks for nothing.
 *
 * Compared with what (the author, 29 Dec 2026): the clubs' whole season, at
 * home or away when that is the choice. Under `min_matches`, with nobody.
 */

import { evaluate, rowsOf, type SeasonSelection, type Venue } from "@/lib/data/seasonFilter";
import type { LabColumns, LabLeagueMatches, LabRankTotals, ProfileMetric, SeasonFilterFile } from "@/lib/data/types";
import { isNoisy, METRIC } from "@/lib/lab/metrics";
import { sumRows } from "@/lib/lab/reference";
import { candidates, fullSide, type Standout } from "@/lib/lab/standouts";
import { readFrom, type ZoneReading } from "@/lib/lab/zones";

import { SEASON_RELIABILITY } from "./reliability";

/** Screen 01's key -> the lab's. Mirrored in src/export/season_reliability.py (IN_THE_LAB). */
const LAB_KEY: Record<string, string> = {
  points: "pts_pm",
  xg_difference: "xgd_pm",
  possession_pct: "possession",
  defensive_line_height: "def_line",
  aerial_win_rate: "aerial_rate",
  field_tilt: "field_tilt",
  progressive_passes: "prog_pm",
  crosses: "crosses_pm",
  xg_set_piece: "sp_xg_pm",
  xg_open_play: "open_xg_pm",
  touches_in_box: "box_touches_pm",
};

/** How many metrics a card holds: two columns of three. */
export const CARD_SIZE = 6;

/** The club's matches as the lab's sums, and the league's mean of each metric. */
export interface SeasonLab {
  matchday: number[];
  /** 1 at home. */
  home: number[];
  t: { [key: string]: LabColumns };
  mean: Record<Venue, Record<string, number>>;
}

const KEYS = [...new Set([...Object.values(LAB_KEY), ...candidates().map((m) => m.key)])];

const totals = (t: SeasonLab["t"], rows: number[]) => sumRows(t, rows) as LabRankTotals;
const at = (home: number[], venue: Venue) => (i: number) => venue === "all" || (home[i] === 1) === (venue === "home");

/** At build time: `file` cut down to what the page sums. */
export function seasonLab(file: LabLeagueMatches, abbr: string): SeasonLab {
  const club = file.clubs.indexOf(abbr);
  const rows = (c: number) => file.club.flatMap((x, i) => (x === c ? [i] : []));
  const mine = rows(club);

  const mean = (venue: Venue) => {
    const clubs = file.clubs.map((_, c) => rows(c).filter(at(file.home, venue))).filter((r) => r.length > 0).map((r) => totals(file.t, r));
    return Object.fromEntries(KEYS.map((key) => {
      const values = clubs.map((t) => METRIC[key].get(t)).filter((v): v is number => v !== null);
      return [key, values.reduce((s, v) => s + v, 0) / values.length];
    }));
  };

  // Only the sums those metrics read.
  const read = new Set<string>();
  const watched = new Proxy(totals(file.t, mine), { get: (t, key) => { read.add(String(key)); return t[key as keyof LabRankTotals]; } });
  KEYS.forEach((key) => METRIC[key].get(watched));
  const cut = (columns: LabColumns): LabColumns =>
    Array.isArray(columns) ? mine.map((i) => columns[i]) : Object.fromEntries(Object.entries(columns).map(([k, c]) => [k, cut(c)]));

  return {
    matchday: mine.map((i) => file.matchday[i]),
    home: mine.map((i) => file.home[i]),
    t: Object.fromEntries(Object.entries(file.t).filter(([k]) => read.has(k)).map(([k, c]) => [k, cut(c)])),
    mean: { all: mean("all"), home: mean("home"), away: mean("away") },
  };
}

export interface SeasonReadings {
  /** By KPI or profile key. */
  byKey: Record<string, ZoneReading>;
  best: Standout[];
  worst: Standout[];
  /** How many metrics the cards choose from. */
  of: number;
}

/** Null with too few matches to compare. */
export function seasonReadings(
  file: SeasonFilterFile, lab: SeasonLab, metrics: ProfileMetric[], selection: SeasonSelection,
): SeasonReadings | null {
  const { venue } = selection;
  const rows = rowsOf(file, selection);
  if (rows.length < file.min_matches) return null;
  const days = new Set(rows.map(([day]) => day));
  const t = totals(lab.t, lab.matchday.flatMap((day, i) => (days.has(day) ? [i] : [])));

  const fromLab = (key: string): ZoneReading | null => {
    const m = METRIC[key];
    const value = m.get(t);
    return value === null ? null : readFrom({ key, better: m.better, noisy: isNoisy(m) }, value, t.matches, lab.mean[venue][key]);
  };
  const season = rowsOf(file, { preset: null, days: null, venue });
  const own = (key: string): ZoneReading | null => {
    const value = evaluate(rows, file.formulas[key], file.columns);
    const whole = evaluate(season, file.formulas[key], file.columns);
    if (value === null || whole === null) return null;
    const metric = metrics.find((m) => m.key === key);
    const scale = metric?.scale === "pct" ? 100 : 1; // the other clubs are in the file as printed
    const others = file.reference[venue][key];
    const mean = (others.reduce((s, v) => s + v / scale, 0) + whole) / (others.length + 1);
    const known = SEASON_RELIABILITY[key];
    if (known === undefined) throw new Error(`"${key}" has no reliability: run python -m src.export.season_reliability --write`);
    const better = metric?.neutral ? null : metric?.invert ? "down" : "up";
    return readFrom({ key, better, noisy: known === null }, value, rows.length, mean, known ?? undefined);
  };

  const keys = ["points", ...file.kpis.map((k) => k.key), ...metrics.map((m) => m.key)];
  const byKey = Object.fromEntries(keys.flatMap((key) => {
    const r = key in LAB_KEY ? fromLab(LAB_KEY[key]) : own(key);
    return r ? [[key, r] as const] : [];
  }));
  const pool = candidates();
  const read = pool.flatMap((m) => { const r = fromLab(m.key); return r ? [{ m, r }] : []; });
  return { byKey, best: fullSide(read, 1, CARD_SIZE), worst: fullSide(read, -1, CARD_SIZE), of: pool.length };
}

/**
 * At build time: a figure both files hold must be the same one, and a trait on one
 * page a trait on the other. Throws when not.
 */
export function assertSameAsLab(file: SeasonFilterFile, lab: SeasonLab, metrics: ProfileMetric[]): void {
  const rows = rowsOf(file, { preset: null, days: null, venue: "all" });
  if (rows.length === 0) return;
  const t = totals(lab.t, lab.matchday.map((_, i) => i));
  const fail = (what: string) => { throw new Error(`filter.json (${file.season}) y lab-matches.json no dicen lo mismo: ${what}.`); };
  if (rows.length !== t.matches) fail(`${rows.length} partidos y ${t.matches}`);
  for (const [key, labKey] of Object.entries(LAB_KEY)) {
    const metric = metrics.find((m) => m.key === key);
    if (metric && metric.neutral !== (METRIC[labKey].better === null)) fail(`${key} es un rasgo de estilo solo en una página`);
    if (!(key in file.formulas)) continue; // the points, which the page reads off the table
    const share = (metric ?? file.kpis.find((k) => k.key === key))?.scale === "pct" ? 100 : 1;
    const [a, b] = [(evaluate(rows, file.formulas[key], file.columns) ?? 0) * share, METRIC[labKey].get(t) ?? 0];
    if (Math.abs(a - b) > 0.005 * Math.max(1, Math.abs(b))) fail(`${key} es ${a} y ${b}`);
  }
}
