/**
 * seasonFilter.ts — screen 01 over any of its matches: the choice, its form in
 * the address, and the page's blocks summed for it.
 *
 * The definitions are not here. `filter.json` ships each metric as a formula
 * over match columns (config.SEASON_FORMULAS), which the export has checked
 * against gold; this file adds, divides, rounds and ranks. `assertWhole` runs
 * at build time: over every match the sums must give the published season, or
 * the site does not build.
 *
 * Compared with what (the author, 29 Dec 2026; md/WEB_DATA.md §6.1): the table
 * is of the same matchdays; the other figures are placed against the whole
 * season of the other clubs, at home or away when that is the choice; the
 * leaders are of the chosen matches alone.
 */

import type {
  LeagueTableRow,
  OverviewKpi,
  OverviewLeaders,
  ProfileMetric,
  ProfileValue,
  SeasonFilterFile,
  SeasonFormula,
} from "@/lib/data/types";

export type Venue = "all" | "home" | "away";

export interface SeasonSelection {
  /** A preset's key, or null. */
  preset: string | null;
  /** Matchdays chosen by hand, ascending; null for all. Ignored with a preset. */
  days: number[] | null;
  venue: Venue;
}

export const WHOLE_SEASON: SeasonSelection = { preset: null, days: null, venue: "all" };

/** The blocks of the page, for the season or for a selection. */
export interface SeasonView {
  kpis: OverviewKpi[];
  table: LeagueTableRow[];
  profile: Record<string, ProfileValue>;
  leaders: OverviewLeaders[];
}

export const isWhole = (s: SeasonSelection) => s.preset === null && s.days === null && s.venue === "all";

/** The chosen matchdays, or null for all of them. */
export function daysOf(file: SeasonFilterFile, s: SeasonSelection): number[] | null {
  return s.preset === null ? s.days : (file.presets.find((p) => p.key === s.preset)?.matchdays ?? null);
}

/* --------------------------------------------------------------------------
 * The address: ?tramo=eder-sarabia or ?jornadas=3-9,12, and &campo=casa|fuera
 * ------------------------------------------------------------------------ */

const VENUE_PARAM: Record<Exclude<Venue, "all">, string> = { home: "casa", away: "fuera" };

/** [3,4,5,9] -> [[3,5],[9,9]]: runs of matchdays the club played in a row. */
export function runs(days: number[], played: number[]): [number, number][] {
  const out: [number, number][] = [];
  for (const d of days) {
    const last = out.at(-1);
    if (last && played.indexOf(d) === played.indexOf(last[1]) + 1) last[1] = d;
    else out.push([d, d]);
  }
  return out;
}

/** Hand-picked matchdays, tidied: played ones only, ascending; all of them is the season. */
export function cleanDays(days: Iterable<number>, played: number[]): number[] | null {
  const wanted = new Set(days);
  const kept = played.filter((d) => wanted.has(d));
  return kept.length === 0 || kept.length === played.length ? null : kept;
}

export function toQuery(s: SeasonSelection, played: number[]): Record<"tramo" | "jornadas" | "campo", string | null> {
  return {
    tramo: s.preset,
    jornadas:
      s.preset === null && s.days
        ? runs(s.days, played).map(([a, b]) => (a === b ? `${a}` : `${a}-${b}`)).join(",")
        : null,
    campo: s.venue === "all" ? null : VENUE_PARAM[s.venue],
  };
}

/** Whatever is not understood is dropped: a stale link opens the season. */
export function fromQuery(q: URLSearchParams, file: SeasonFilterFile, played: number[]): SeasonSelection {
  const preset = file.presets.find((p) => p.key === q.get("tramo"))?.key ?? null;
  const days = (q.get("jornadas") ?? "").split(",").flatMap((part) => {
    const m = /^(\d{1,2})(?:-(\d{1,2}))?$/.exec(part);
    return m ? played.filter((d) => d >= Number(m[1]) && d <= Number(m[2] ?? m[1])) : [];
  });
  const campo = q.get("campo");
  return {
    preset,
    days: preset === null ? cleanDays(days, played) : null,
    venue: campo === VENUE_PARAM.home ? "home" : campo === VENUE_PARAM.away ? "away" : "all",
  };
}

/* --------------------------------------------------------------------------
 * The sums
 * ------------------------------------------------------------------------ */

const round = (v: number, decimals: number) => {
  const f = 10 ** decimals;
  const out = Math.round(v * f + Number.EPSILON) / f;
  return out === 0 ? 0 : out; // never -0
};

/** sum(num) / sum(den), or per match with no `den`. Null when there is nothing to divide by. */
function evaluate(rows: number[][], formula: SeasonFormula, columns: string[]): number | null {
  const total = (part: Record<string, number>) =>
    Object.entries(part).reduce((sum, [c, w]) => {
      const i = columns.indexOf(c) + 2; // after matchday and venue
      return sum + w * rows.reduce((s, row) => s + row[i], 0);
    }, 0);
  const den = formula.den ? total(formula.den) : rows.length;
  return den ? total(formula.num) / den : null;
}

/** 1 = best; ties share a place. `peers` are the other clubs. */
const placeOf = (value: number, peers: number[], lowerIsBetter = false) =>
  1 + peers.filter((x) => (lowerIsBetter ? x < value : x > value)).length;

/** The standings of some matches: every club's, at home, away or both. */
function standings(file: SeasonFilterFile, clubs: LeagueTableRow[], days: Set<number> | null, venue: Venue): LeagueTableRow[] {
  const sums = new Map(
    clubs.map((c) => [c.team_id, { played: 0, won: 0, drawn: 0, lost: 0, goals_for: 0, goals_against: 0, xg_for: 0, xg_against: 0 }]),
  );
  const add = (id: number, gf: number, ga: number, xf: number, xa: number) => {
    const s = sums.get(id)!;
    s.played += 1;
    if (gf > ga) s.won += 1;
    else if (gf < ga) s.lost += 1;
    else s.drawn += 1;
    s.goals_for += gf;
    s.goals_against += ga;
    s.xg_for += xf;
    s.xg_against += xa;
  };
  for (const [day, home, away, gh, ga, xh, xa] of file.results) {
    if (days && !days.has(day)) continue;
    if (venue !== "away") add(home, gh, ga, xh, xa);
    if (venue !== "home") add(away, ga, gh, xa, xh);
  }
  const rows = clubs.map((club) => {
    const s = sums.get(club.team_id)!;
    return {
      ...club,
      ...s,
      goal_difference: s.goals_for - s.goals_against,
      points: 3 * s.won + s.drawn,
      xg_for: round(s.xg_for, 1),
      xg_against: round(s.xg_against, 1),
      xg_difference: round(s.xg_for - s.xg_against, 1),
    };
  });
  // Points, goal difference, goals scored: gold's rule, level clubs sharing a place.
  const order = (a: LeagueTableRow, b: LeagueTableRow) =>
    b.points - a.points || b.goal_difference - a.goal_difference || b.goals_for - a.goals_for;
  rows.sort((a, b) => order(a, b) || a.name.localeCompare(b.name) || a.team_id - b.team_id);
  return rows.map((row) => ({ ...row, position: 1 + rows.filter((other) => order(other, row) < 0).length }));
}

/**
 * The page's blocks for a selection. `whole` gives what does not change: the
 * clubs, the KPIs' order and units. Null when no match is left (a matchday
 * played away, asked for at home).
 */
export function seasonView(
  file: SeasonFilterFile,
  whole: SeasonView,
  metrics: ProfileMetric[],
  teamId: number,
  selection: SeasonSelection,
): (SeasonView & { played: number }) | null {
  const list = daysOf(file, selection);
  const days = list && new Set(list);
  const { venue } = selection;
  const rows = file.matches.filter(([day, home]) => (!days || days.has(day)) && (venue === "all" || (home === 1) === (venue === "home")));
  const n = rows.length;
  if (n === 0) return null;

  const placed = n >= file.min_matches;
  const reference = file.reference[venue];
  const table = standings(file, whole.table, days, venue);
  const me = table.find((t) => t.team_id === teamId)!;

  const share = (key: string, of: string) => {
    const a = evaluate(rows, file.formulas[key], file.columns) ?? 0;
    const b = evaluate(rows, file.formulas[of], file.columns) ?? 0;
    return b ? round((100 * a) / b, 1) : 0;
  };

  const kpis = whole.kpis.map((kpi): OverviewKpi => {
    const second = (value: number) => kpi.secondary && { key: kpi.secondary.key, value };
    if (kpi.key === "points") {
      return { ...kpi, value: me.points, rank: placed ? me.position : null, secondary: second(round(me.points / n, 1)) };
    }
    const spec = file.kpis.find((k) => k.key === kpi.key)!;
    const formula = file.formulas[kpi.key];
    const rate = evaluate(rows, formula, file.columns) ?? 0;
    // The card prints a count's total and ranks it per match.
    const value = spec.scale === "pct" ? rate * 100 : formula.den ? rate : rate * n;
    // Rounded as the peers in the file are, or a tie would not be one.
    const comparable = spec.scale === "pct" ? round(value, spec.decimals) : round(rate, 4);
    return {
      ...kpi,
      value: round(value, spec.decimals),
      rank: placed ? placeOf(comparable, reference[kpi.key]) : null,
      secondary:
        kpi.secondary?.key === "set_piece_goal_share"
          ? second(share("set_piece_goals_for", "goals_for"))
          : second(round(rate, 1)),
    };
  });

  const profile = Object.fromEntries(
    metrics.map((m): [string, ProfileValue] => {
      const raw = evaluate(rows, file.formulas[m.key], file.columns);
      if (raw === null) return [m.key, { v: null, p: null, rank: null }];
      const v = round(m.scale === "pct" ? raw * 100 : raw, m.decimals);
      if (!placed) return [m.key, { v, p: null, rank: null }];
      const peers = reference[m.key];
      const atOrBelow = 1 + peers.filter((x) => (m.invert ? x >= v : x <= v)).length;
      return [m.key, { v, p: Math.round((100 * atOrBelow) / (peers.length + 1)), rank: placeOf(v, peers, m.invert) }];
    }),
  );

  // Leaders: the rows of the club's own matches in the selection.
  const chosen = new Set(rows.map(([day]) => day));
  const played = new Map<number, number[]>(); // player -> minutes, then one sum per metric
  for (const [day, player, ...values] of file.leaders.rows) {
    if (!chosen.has(day)) continue;
    const sums = played.get(player);
    if (sums) values.forEach((v, i) => (sums[i] += v));
    else played.set(player, values);
  }
  const leaders = file.leaders.metrics.map((m, i) => ({
    key: m.key,
    unit: m.unit,
    rows: [...played]
      .map(([player, sums]) => ({
        ...file.leaders.players[player],
        minutes: sums[0],
        raw: m.per_90 ? (sums[0] ? (sums[i + 1] * 90) / sums[0] : 0) : sums[i + 1],
      }))
      .filter(
        (row) =>
          // A count of zero is not a leader; a rate needs its share of the minutes.
          (m.gated ? row.minutes >= n * file.min_minutes_per_match : row.raw > 0) &&
          !(m.exclude_gk && row.position_group === "GK"),
      )
      .sort((a, b) => b.raw - a.raw || b.minutes - a.minutes || a.name.localeCompare(b.name) || a.player_id - b.player_id)
      .slice(0, file.leaders.size)
      .map(({ minutes: _minutes, raw, ...row }) => ({ ...row, value: round(raw, m.per_90 ? 2 : 0) })),
  }));

  return { kpis, table, profile, leaders, played: n };
}

/** Over every match, the sums above must be the published season. Throws when not. */
export function assertWhole(file: SeasonFilterFile, whole: SeasonView, metrics: ProfileMetric[], teamId: number): void {
  const ours = seasonView(file, whole, metrics, teamId, WHOLE_SEASON);
  if (!ours) return;
  const check = (what: string, a: number | null, b: number | null, step: number) => {
    // One step of the last decimal: the export rounds before the page sums.
    if (a === b || (a !== null && b !== null && Math.abs(a - b) <= step * 1.01)) return;
    throw new Error(`filter.json (${file.season}) no reproduce la temporada: ${what} es ${a} y se publica ${b}.`);
  };
  ours.kpis.forEach((k, i) => check(k.key, k.value, whole.kpis[i].value, Number.isInteger(k.value) ? 0 : 0.1));
  metrics.forEach((m) => check(m.key, ours.profile[m.key].v, whole.profile[m.key]?.v ?? null, 10 ** -m.decimals));
  for (const row of ours.table) {
    const published = whole.table.find((t) => t.team_id === row.team_id)!;
    for (const key of ["position", "played", "points", "goals_for", "goals_against"] as const) check(`${row.name}, ${key}`, row[key], published[key], 0);
    check(`${row.name}, xg_difference`, row.xg_difference, published.xg_difference, 0.1);
  }
  ours.leaders.forEach((box, i) => box.rows.forEach((row, j) => check(`${box.key} ${row.name}`, row.value, whole.leaders[i].rows[j]?.value ?? null, 0.01)));
}
