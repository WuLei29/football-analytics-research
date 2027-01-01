/**
 * types.ts — the TypeScript half of the data contract.
 *
 * Every interface here mirrors one file written by `src/export/` in this
 * repository. The full contract, field by field with its gold/silver source,
 * is `md/WEB_DATA.md`; the section number is cited above each block.
 *
 * HAND-WRITTEN FOR NOW. `WEB_DATA.md` §12 specifies `python -m src.export
 * --emit-types`, which would generate this file from the exporters themselves
 * so that a renamed Python field breaks the TypeScript build. That generator
 * needs the exporters to return dataclasses (only `SeasonMeta` does today), so
 * it is still open — `WEB_DATA.md` §14 item 2. Until it lands, a field renamed
 * in Python must be renamed here by hand.
 *
 * Conventions that hold in every file (WEB_DATA.md, "Rules that hold
 * everywhere"):
 *   - `null` means "not applicable or not yet computable", never 0.
 *   - Coordinates are metres on a 105 x 68 pitch, rounded to 0.1.
 *   - Every share is already scaled for display: `possession_pct` is 41.7.
 *   - Dates are `YYYY-MM-DD`; `generated_at` is `YYYY-MM-DDTHH:MM:SSZ`.
 */

/** The envelope every published file carries (§2). */
export interface Envelope {
  schema_version: number;
  generated_at: string;
}

/**
 * The schema version this build of the site understands. A file stamped with
 * anything else means the export and the site are out of step.
 */
export const SCHEMA_VERSION = 4;

/* ==========================================================================
 * manifest.json  (WEB_DATA.md §4)
 * ======================================================================== */

/**
 * One published season of one competition, with its coverage facts.
 * Coverage is DERIVED, never read from `silver.competition_seasons.status`,
 * which stays 'active' forever (§3.5).
 */
export interface SeasonRef {
  /** URL form, `YYYY-YY`. The only season identifier that appears in a path. */
  slug: string;
  /** Human form, `2025/2026`. */
  label: string;
  /** Internal key. Never appears in a URL; kept so a bug can be traced back. */
  competition_season_id: number;
  competition_code: string;
  competition_name: string;
  tier_level: number;
  num_teams: number;
  matchdays_scheduled: number;
  /**
   * Greatest n such that matchdays 1..n are ALL loaded. Not max(matchday):
   * 2026/27 has an early MD6 fixture loaded while only 1-3 are complete.
   */
  matchdays_complete: number;
  /** Highest matchday with any match loaded. */
  last_matchday_loaded: number;
  /** Every club in the league has played every scheduled matchday. */
  league_complete: boolean;
  first_match_date: string | null;
  through_match_date: string | null;
}

/** A published club's coverage within one season. */
export interface TeamSeasonRef {
  slug: string;
  matches_played: number;
  /**
   * THIS club has finished its season — not the same as `league_complete`,
   * since another side may still owe a postponed match.
   */
  is_final: boolean;
}

/** A published club. Adding one is a single entry in `EXPORT_TEAMS`. */
export interface TeamRef {
  slug: string;
  team_id: number;
  name: string;
  short_name: string;
  abbreviation: string;
  city: string | null;
  /** Newest season first, matching `Manifest.seasons`. */
  seasons: TeamSeasonRef[];
}

export interface Manifest extends Envelope {
  source: {
    provider: string;
    /** A key, not prose. The methodology page renders the sentence. */
    metrics_note: string;
  };
  /** What `/` opens: the newest season of the first published club. */
  default: { team: string; season: string };
  /** Newest first. */
  seasons: SeasonRef[];
  teams: TeamRef[];
}

/* ==========================================================================
 * league/{season}/table.json  (WEB_DATA.md §5)
 * ======================================================================== */

/**
 * One club's row in the league table. Zone markers (1-4, 5, 18-20) are
 * presentation and are deliberately not in the data.
 */
export interface LeagueTableRow {
  position: number;
  team_id: number;
  /** Non-null only for published clubs, i.e. the ones with pages to link to. */
  slug: string | null;
  name: string;
  short_name: string;
  abbr: string;
  /** The club's colour, `#rrggbb` (§3.8). */
  color: string;
  /** `/brand/crests/{abbr}.png`, or null when no crest is supplied (§3.8). */
  crest: string | null;
  played: number;
  won: number;
  drawn: number;
  lost: number;
  goals_for: number;
  goals_against: number;
  goal_difference: number;
  xg_for: number;
  xg_against: number;
  xg_difference: number;
  points: number;
}

/** Which of the four team-profile cards a metric belongs to. */
export type ProfileCard =
  | "defensive"
  | "possession"
  | "progression"
  | "finishing";

/** Descriptor for one of the 24 team-profile metrics (§5.1). */
export interface ProfileMetric {
  key: string;
  card: ProfileCard;
  /**
   * `count` metrics are divided by matches played before comparison
   * (WEB_PLAN.md §9.5); `rate` metrics are already normalised.
   */
  kind: "count" | "rate";
  scale: "raw" | "pct";
  decimals: number;
  /** True where LOWER is better (fouls): percentile and rank are inverted. */
  invert: boolean;
  /** A trait of style (the defensive line): a place, but no verdict colour. */
  neutral: boolean;
}

/**
 * A metric's value and its percentile among the clubs of that season.
 * `p` is null when the clubs show no variance (the export's guard).
 */
export interface ProfileValue {
  v: number | null;
  /** Percentile among the clubs, 0-100: the length of the bar. */
  p: number | null;
  /** Place among the clubs, 1 = best (highest, if the metric is neutral). */
  rank: number | null;
}

export interface LeagueTable extends Envelope {
  season: string;
  competition_name: string;
  matchdays_scheduled: number;
  league_complete: boolean;
  /** Ordered by `position` ascending. */
  table: LeagueTableRow[];
  profile: {
    metrics: ProfileMetric[];
    /** One entry per club, keyed inside by `ProfileMetric.key`. */
    values: { team_id: number; metrics: Record<string, ProfileValue> }[];
  };
}

/* ==========================================================================
 * teams/{team}/{season}/overview.json  (WEB_DATA.md §6)
 * ======================================================================== */

/** One KPI card of the strip at the top of screen 01. */
export interface OverviewKpi {
  key: string;
  value: number;
  unit: string | null;
  /** Rank among `peer_n` clubs, 1 = best (the export sets the direction). */
  rank: number | null;
  peer_n: number;
  /** The small italic note under the value, when the design has one. */
  secondary: { key: string; value: number } | null;
}

/** One played match, as the form strip and the match list read it. */
export interface OverviewMatch {
  match_id: number;
  matchday: number;
  date: string;
  is_home: boolean;
  opponent_team_id: number;
  opponent_name: string;
  opponent_short_name: string;
  opponent_abbr: string;
  /** The opponent's colour and crest (null when none is supplied), §3.8. */
  opponent_color: string;
  opponent_crest: string | null;
  goals_for: number;
  goals_against: number;
  result: "W" | "D" | "L";
  xg_for: number;
  xg_against: number;
  xt_for: number;
  xt_against: number;
}

/** One row of a player-leaders box. Each row links to that player's page. */
export interface LeaderRow {
  player_id: number;
  name: string;
  shirt_number: number | null;
  position_group: string | null;
  value: number;
}

export interface OverviewLeaders {
  key: string;
  unit: string | null;
  /** Sorted descending; row 0 is rendered inverted. */
  rows: LeaderRow[];
}

export interface Overview extends Envelope {
  team: { team_id: number; slug: string; short_name: string; abbr: string };
  season: {
    slug: string;
    label: string;
    matches_played: number;
    matchdays_complete: number;
    matchdays_scheduled: number;
    is_final: boolean;
  };
  record: {
    points: number;
    points_per_match: number;
    won: number;
    drawn: number;
    lost: number;
    goals_for: number;
    goals_against: number;
    league_position: number | null;
    /** e.g. "DWWLL", oldest first. */
    form_last_5: string;
  };
  /** Ordered by matchday ascending. */
  matches: OverviewMatch[];
  /**
   * The two rolling charts: a 5-match trailing mean, one point per matchday
   * from MD5 onwards, so `points` is shorter than `matches`.
   */
  rolling: {
    window: number;
    points: {
      matchday: number;
      xg_difference: number;
      xt_difference: number;
    }[];
  };
  kpis: OverviewKpi[];
  leaders: OverviewLeaders[];
}

/** sum(num) / sum(den) over match columns, each with its weight; per match when `den` is null. */
export interface SeasonFormula {
  num: Record<string, number>;
  den: Record<string, number> | null;
}

/** A named group of matches: a coach's spell or half of the calendar. */
export interface SeasonPreset {
  /** The `?tramo=` value. */
  key: string;
  kind: "period" | "half";
  /** The coach's name; null for a half, which the page names. */
  label: string | null;
  /** The club's played matchdays inside it, ascending. */
  matchdays: number[];
}

/**
 * `teams/{team}/{season}/filter.json` (WEB_DATA.md §6.1): the matches screen 01
 * sums for its filter, and how. Read by `lib/data/seasonFilter.ts` only.
 */
export interface SeasonFilterFile extends Envelope {
  season: string;
  /** Under this many matches a figure has no place in the league. */
  min_matches: number;
  /** Minutes per match of the selection that a per-90 leader needs. */
  min_minutes_per_match: number;
  presets: SeasonPreset[];
  formulas: Record<string, SeasonFormula>;
  kpis: { key: string; scale: "raw" | "pct"; decimals: number }[];
  columns: string[];
  /** The club's: `[matchday, 1 home / 0 away, one value per column...]`. */
  matches: number[][];
  /** The other clubs' season values of each metric, over the matches of that venue. */
  reference: Record<"all" | "home" | "away", Record<string, number[]>>;
  /** Every league match: `[matchday, home id, away id, goals h, goals a, xG h, xG a]`. */
  results: number[][];
  leaders: {
    size: number;
    metrics: { key: string; unit: string | null; per_90: boolean; gated: boolean; exclude_gk: boolean }[];
    players: Omit<LeaderRow, "value">[];
    /** `[matchday, index in players, minutes, one value per metric...]`. */
    rows: number[][];
  };
}

/* ==========================================================================
 * teams/{team}/{season}/matches/{match_id}.json  (WEB_DATA.md §7)
 *
 * The largest file the site reads, and the only one built from silver.events.
 * Eight blocks, one key each. Two conventions carry the risk, both settled by
 * the export before the site sees the numbers (§3.1):
 *
 *   - Coordinates are FINAL. Both sides are stored attacking towards x = 105,
 *     and the export has already mirrored the opponent in `shots` — the one
 *     both-team figure. No component flips anything.
 *   - The two sides are named `home` and `away`, and `match.team_side` says
 *     which of them is the published club, so no page has to work it out from
 *     a team id.
 * ======================================================================== */

/** One club's side of the match header. */
export interface MatchSide {
  team_id: number;
  short_name: string;
  abbr: string;
  /** The club's colour (§3.8); the opponent's replaces --color-rival on the page. */
  color: string;
  /** Crest path, or null when none is supplied (§3.8). */
  crest: string | null;
  goals: number;
  goals_ht: number | null;
  xg: number;
}

export interface MatchHeader {
  match_id: number;
  matchday: number;
  /** Calendar date, `YYYY-MM-DD`. */
  date: string;
  competition_name: string;
  season: string;
  venue: string | null;
  /** Includes stoppage: 97 on a long match. The momentum axis runs to it. */
  match_length_min: number;
  /** Which of the two sides is the club this site publishes. */
  team_side: "home" | "away";
  home: MatchSide;
  away: MatchSide;
}

/**
 * xT per (period, minute), both sides positive. The site draws `away`
 * downwards. Bins arrive in PLAYING order — every first-half minute, then
 * every second-half minute — and the chart places them by position: the clock
 * restarts at 45 for the second half, so "minute 46" exists twice in a match
 * with stoppage time and the minute alone cannot be an x coordinate.
 */
export interface MomentumBinData {
  period: 1 | 2;
  minute: number;
  home: number;
  away: number;
}

/** A vertical rule on the momentum chart. `label_key` is translated here. */
export interface MomentumMarkerData {
  period: 1 | 2;
  minute: number;
  type: "goal" | "sub" | "card" | "period";
  /** Null on half time, which belongs to neither side. */
  side: "home" | "away" | null;
  label_key: string;
  player_id: number | null;
  name: string | null;
  /** Subs only: the player replaced (1 Nov 2026). Null when unpaired. */
  off_name?: string | null;
  /** Goals only: scored in his own net. `side` is who it counts for, `name` the scorer. */
  own_goal?: boolean;
}

/** One passing pair. `ab` = from -> to, `ba` = to -> from (1 Nov 2026). */
export interface NetworkEdgeData {
  from: number;
  to: number;
  passes: number;
  passes_ab?: number;
  passes_ba?: number;
  key_passes_ab?: number;
  key_passes_ba?: number;
  assists_ab?: number;
  assists_ba?: number;
}

export interface MatchNetwork {
  /** Whose network it is; the rival's ships under `rival.network`. */
  side: "home" | "away";
  min_combinations: number;
  nodes: {
    player_id: number;
    surname: string;
    shirt_number: number | null;
    x: number;
    y: number;
    touches: number;
  }[];
  edges: NetworkEdgeData[];
}

/**
 * Passing flows (WEB_DATA §7.1, 12 Nov 2026): completed open-play passes of
 * the published team counted zone -> zone (gold.pitch_zones ids), whoever
 * passed. `edges` holds only pairs with n >= min_passes.
 */
export interface MatchFlows {
  min_passes: number;
  open_play_passes: number;
  same_zone: number;
  edges: { from: number; to: number; n: number }[];
  origins: { zone_id: number; n: number }[];
}

/** One of the twenty stat rows, in the design's order (§7.2). */
export interface MatchTotal {
  key: string;
  home: number | null;
  away: number | null;
  /** Attempts, on the row that prints "completed/attempted" (the crosses). */
  home_of?: number;
  away_of?: number;
}

/** One shot, both teams, already in the published team's frame. */
export interface MatchShot {
  shot_id: number;
  side: "home" | "away";
  player_id: number | null;
  name: string;
  minute: number;
  x: number;
  y: number;
  xg: number;
  body_part: string;
  outcome: string;
  play_pattern: string | null;
  first_time: boolean | null;
  big_chance: boolean;
  /** Opta's goalmouth frame (posts 45.2/54.8, crossbar 38). NOT mirrored. */
  goal_mouth_y: number | null;
  goal_mouth_z: number | null;
  /**
   * Index into `sequences[]` of the chain this event belongs to; null when
   * the page cannot draw it (an opponent's event, a chain under three
   * actions). A click on the mark opens it. Absent in files exported before
   * 22 Oct 2026, which link nothing.
   */
  s?: number | null;
}

/**
 * One own goal, for the shot maps (28 Dec 2026). Not a shot: it is never in
 * `shots`, and nothing that counts shots or goals scored reads this list.
 */
export interface MatchOwnGoal {
  /** The team that BENEFITS: the end of the pitch it is drawn at. */
  side: "home" | "away";
  /** Its scorer, who plays for the other team. */
  player_id: number | null;
  name: string;
  minute: number;
  /** In the published team's frame, as `shots`. */
  x: number;
  y: number;
  /** The published team's chain that forced it; null as in `MatchShot.s`. */
  s: number | null;
}

/** The 12 x 8 surface of `xt.py`, non-zero cells only (§3.3). */
export interface MatchXtGrid {
  side: "home" | "away";
  cols: number;
  rows: number;
  cells: { cx: number; cy: number; xt: number }[];
}

/**
 * The open-play xT sum on the 30 zones of `gold.pitch_zones`, non-zero zones only.
 * This is what the page draws; `xt_grid` stays in the file for a reader who
 * wants the model's own grid.
 */
export interface MatchXtZones {
  side: "home" | "away";
  cells: { zone_id: number; value: number }[];
}

/** The rival's side of the Espanyol / rival switches, in its OWN attacking frame (29 Dec 2026). */
export interface MatchRival {
  network: MatchNetwork;
  flows: MatchFlows;
  xt_zones: MatchXtZones;
}

/** How the play of a recovery or a pass ended after it (WEB_DATA §7.1, 1 Jan 2027). */
export interface PlayEnding {
  end?: "shot" | "goal" | null;
  /** The shot is in another chain of the play, which the linked one does not show. */
  end_later?: true;
}

/** The team's 30 open-play progressive passes and carries of most VAEP. */
export interface MatchProgression extends PlayEnding {
  kind: "pass" | "carry";
  x: number;
  y: number;
  end_x: number;
  end_y: number;
  xt: number | null;
  vaep: number | null;
  /** Opta's Q155. False says only that Opta did not flag it, not "along the ground". */
  chipped: boolean;
  completed: boolean;
  /** For the hover card. Absent before 22 Oct 2026, like `s`. */
  minute?: number;
  player?: string | null;
  /**
   * Index into `sequences[]` of the chain this event belongs to; null when
   * the page cannot draw it (an opponent's event, a chain under three
   * actions). A click on the mark opens it. Absent in files exported before
   * 22 Oct 2026, which link nothing.
   */
  s?: number | null;
}

export interface MatchDefence {
  /** Average defensive line, in the attacking frame: low means deep. */
  line_x: number | null;
  actions: (PlayEnding & {
    type: string;
    x: number;
    y: number;
    outcome: "won" | "lost";
    minute: number;
    player: string | null;
    /**
     * Index into `sequences[]` of the chain this event belongs to; null when
     * the page cannot draw it (an opponent's event, a chain under three
     * actions). A click on the mark opens it. Absent in files exported before
     * 22 Oct 2026, which link nothing.
     */
    s?: number | null;
  })[];
}

/** One action of a chain, for the detailed sequence view (§7.3). */
export interface MatchSequenceAction {
  kind: "pass" | "cross" | "carry" | "take_on" | "shot" | "clearance" | "other";
  /** `silver.events.event_type` as a snake_case key, e.g. `ball_recovery`. */
  type: string;
  /** Match clock of the action (20 Sep 2026). */
  minute: number | null;
  second: number | null;
  x: number;
  y: number;
  /**
   * Null on a point event: a take-on, anything with no destination. On a shot
   * (20 Sep 2026) it is the goal line at the goalmouth y, in metres.
   */
  end_x: number | null;
  end_y: number | null;
  player_id: number | null;
  surname: string | null;
  shirt_number: number | null;
  outcome: "success" | "fail";
  /** Only present on a shot. */
  xg?: number | null;
  /** Only on an offside pass (28 Dec 2026): the team-mate caught offside. */
  offside?: string;
  /**
   * The opponent's events this action explains, absent when none (28 Dec
   * 2026): `attempted_tackle`, `challenge`, `tackle`, `aerial`, `deflection`
   * or `touch`, translated by `sequenceRival` in `lib/labels.ts`.
   */
  rivals?: { type: string; surname: string }[];
}

/**
 * One possession sequence of the published team with 3+ events, best xT first.
 * `rank` is 1..12 on the twelve the design draws and null on the rest: the
 * page takes the first twelve as they come and never re-sorts.
 */
export interface MatchSequence {
  sequence_id: string;
  rank: number | null;
  period: number;
  minute: number;
  second: number;
  duration_s: number;
  events: number;
  passes: number;
  xt: number | null;
  xg: number | null;
  /** The highest chance of scoring it reached before a shot, 0-1; null when a shot is all there was. */
  danger: number | null;
  /** The share of La Liga's plays of the season with less danger, 0-99.9. `sequences[]` of a match file only. */
  danger_pct?: number | null;
  /** Zone id of `gold.pitch_zones` (30-zone grid), not the 12 x 8 grid. */
  start_zone: number | null;
  start_trigger: string | null;
  /**
   * `start_trigger` with a `pass` start refined into its restart — `throw_in`,
   * `free_kick`, `goal_kick`, `corner`, `kick_off` (20 Sep 2026, §7.3).
   */
  start_kind: string | null;
  outcome: string | null;
  /** How a `turnover` lost the ball, from the last action; null otherwise. */
  end_action: string | null;
  primary_phase: string | null;
  /**
   * The row title (WEB_DATA §7.6): the tipo de jugada of the PLAY the chain
   * belongs to, `gold.plays.play_type` (md/GOLD_PLAYS.md §3, since 6 Dec 2026;
   * before, the export's own ladder over the phase flags). Optional because
   * fixtures and files exported before 21 Sep 2026 lack it.
   */
  kind?: string | null;
  /**
   * The segunda jugada flag (6 Dec 2026): the chain continues an earlier
   * chain of the same play, after an opponent touch that never gave them the
   * ball (GOLD_PLAYS.md §2). Optional for the same reason as `kind`.
   */
  second_play?: boolean;
  final_third_entry: boolean;
  penalty_box_entry: boolean;
  ends_in_shot: boolean;
  /** Simplified trace: start, end and up to 6 waypoints. */
  points: [number, number][];
  /** Every event of the chain, for the detailed view. */
  actions: MatchSequenceAction[];
}

/** A 1-2 action chain of a play the sequence lab lists (WEB_DATA §7.3). */
export type MatchShortChain = Omit<MatchSequence, "rank" | "points">;

/** One of the four player boxes, both teams, six rows each. */
export interface MatchPlayerBox {
  key: string;
  rows: {
    player_id: number;
    name: string;
    side: "home" | "away";
    abbr: string;
    value: number;
    /** Only on the xG + xA box, which has to name its two parts. */
    components?: Record<string, number | null>;
  }[];
}

export interface MatchFile extends Envelope {
  match: MatchHeader;
  momentum: { bins: MomentumBinData[]; markers: MomentumMarkerData[] };
  network: MatchNetwork;
  flows: MatchFlows;
  totals: MatchTotal[];
  shots: MatchShot[];
  own_goals: MatchOwnGoal[];
  xt_grid: MatchXtGrid;
  xt_zones: MatchXtZones;
  rival: MatchRival;
  progression: MatchProgression[];
  defence: MatchDefence;
  sequences: MatchSequence[];
  /** Danger, in %: half of La Liga's plays of the season stay under the first; the top 10% and 1% start at the others. */
  danger_scale: [number, number, number];
  /** Apart from `sequences`, whose order the maps' `s` indexes. */
  short_chains?: MatchShortChain[];
  players: MatchPlayerBox[];
}

/* ==========================================================================
 * teams/{team}/{season}/squad.json  (WEB_DATA.md §8)
 *
 * Every player who has played for the club this season, in tab-strip order:
 * GK -> CB -> RB -> LB -> MID -> AM -> W -> ST, then minutes. One player page
 * is built per row.
 * ======================================================================== */

/** The two lines of the name block: Opta `known_name` when set. */
export interface PlayerName {
  /** Given name line; empty for a one-word known name. */
  first: string;
  /** Surname line, the H1 and the tab pill. */
  last: string;
  full: string;
}

export interface SquadPlayer {
  player_id: number;
  name: PlayerName;
  shirt_number: number | null;
  /** Primary formation-slot position: GK CB RB LB DM CM AM RW LW ST. */
  position: string | null;
  position_group: string | null;
  /** Percentile role: GK CB RB LB MID AM W ST. */
  role: string | null;
  matches: number;
  starts: number;
  minutes: number;
}

export interface Squad extends Envelope {
  team: string;
  season: string;
  /** The §3.6 percentile gate for this club so far, in minutes. */
  min_minutes: number;
  players: SquadPlayer[];
}

/* ==========================================================================
 * teams/{team}/{season}/players/{player_id}.json  (WEB_DATA.md §9,
 * README-PLAYER "Data contract")
 *
 * Screen 03. Every coordinate is the player's own event in his team's
 * attacking frame: drawn as shipped, low y at the bottom.
 * ======================================================================== */

export interface PlayerBio {
  player_id: number;
  name: PlayerName;
  shirt_number: number | null;
  nationality: string | null;
  /** `left | right | both`, from event foot qualifiers. */
  preferred_foot: string | null;
  height_cm: number | null;
  date_of_birth: string | null;
  /** On the season's last match date; null without a date of birth. */
  age: number | null;
  position: string | null;
  position_group: string | null;
  role: string;
  /** Primary position under 60 % of minutes (GOLD_LAYER §4.6.2). */
  is_utility: boolean;
  /** Share of minutes in the primary position, display-scaled (62). */
  primary_position_pct: number | null;
  matches: number;
  starts: number;
  minutes: number;
  subbed_off: number;
  yellow_cards: number;
  red_cards: number;
  penalties_taken: number;
  penalties_scored: number;
}

/**
 * One match the player played, in date order. The page's match filter
 * selects among these; every map row and sequence points at one by its index
 * (`m`). The bio counts and `kpi_parts` add up to the season figures — the
 * export checks it.
 */
export interface PlayerMatch {
  match_id: number;
  matchday: number;
  date: string;
  is_home: boolean;
  opponent_abbr: string;
  opponent_short_name: string;
  goals_for: number;
  goals_against: number;
  started: boolean;
  subbed_off: boolean;
  minutes: number;
  yellow_cards: number;
  red_cards: number;
  penalties_taken: number;
  penalties_scored: number;
  /** The `gold.player_match_stats` columns the role's KPIs are rebuilt from. */
  kpi_parts: Record<string, number>;
}

/**
 * How a KPI is rebuilt over a selection of matches: sum(num) / sum(den), or
 * sum(num) * 90 / minutes when `per90`. Coefficients may be negative
 * (goals prevented = xG faced − goals conceded).
 */
export interface KpiFormula {
  num: Record<string, number>;
  den: Record<string, number> | null;
  per90: boolean;
}

/** One of the four headline KPIs of the profile card, in display order: per
    90 or a rate, and always a metric of the role's percentile cards. */
export interface PlayerKpi {
  key: string;
  /** Display-scaled: a pct arrives as 64.2. Season value. */
  value: number | null;
  scale: "raw" | "pct";
  decimals: 0 | 1 | 2 | 3;
  /** The percentile the cards print for this metric; null when not ranked
      (under the minutes gate, or a rate under its attempt floor). */
  percentile: number | null;
  /** The line under the figure: the sum, "num de den", or "ajustadas". */
  sub: "total" | "share" | "adjusted";
  total_decimals: 0 | 1 | 2 | 3;
  formula: KpiFormula;
}

/**
 * Every map row ends on `minute` and `s`: the match minute, and the index
 * into `sequences.index` of the chain the event belongs to — null when it is
 * in no chain the page can draw (an opponent's possession, or one shorter
 * than `sequences.min_events`). A click on a mark with an `s` opens that
 * chain in the sequence block.
 */
type Tail = [minute: number | null, s: number | null];

/**
 * A compact pass: `[x, y, end_x, end_y, flags, m, xt, minute, s]`. Flag
 * bits: 1 completed, 2 progressive, 4 key pass, 8 assist (`PASS_FLAG`). `m`
 * indexes `matches`. Chronological.
 */
export type PassRow = [...CarryRow, number | null];
export const PASS_FLAG = { completed: 1, progressive: 2, keyPass: 4, assist: 8, restart: 16 } as const;

/**
 * A carry of 5 m or more, a pass row without the VAEP: `[x, y, end_x, end_y, flags, m,
 * xt, minute, s]`. Flag bits: 1 completed, 2 progressive, 4 ten metres or
 * more, 8 twenty or more (`CARRY_FLAG`), measured before rounding.
 */
export type CarryRow = [number, number, number, number, number, number, number | null, ...Tail];
export const CARRY_FLAG = { completed: 1, progressive: 2, ten: 4, twenty: 8 } as const;

/**
 * A reception, every one the player had: `[x, y, flags, m, minute, s]`.
 * Flag bits: 1 progressive (progressive pass, first action within 5 m of its
 * end), 2 in the box (`RX_FLAG`). The point is the pass end.
 */
export type ReceptionRow = [number, number, number, number, ...Tail];
export const RX_FLAG = { progressive: 1, inBox: 2 } as const;

/** A touch: `[x, y, t, m, minute, s]`; `t` indexes `touch_types`. */
export type TouchRow = [number, number, number, number, ...Tail];

/** Touches or receptions in one zone of one match: `[m, zone_id, count]`. */
export type ZoneRow = [number, number, number];

/** A defensive action: `[type, x, y, won 0|1, minute, m, s]`. */
export type DefenceRow = [string, number, number, number, number | null, number, number | null];

/** The match file's `MatchShot` without `side` and `name`. */
export interface PlayerShot {
  shot_id: number;
  match_id: number;
  matchday: number;
  minute: number;
  x: number;
  y: number;
  xg: number;
  body_part: string;
  outcome: string;
  play_pattern: string | null;
  first_time: boolean | null;
  big_chance: boolean;
  goal_mouth_y: number | null;
  goal_mouth_z: number | null;
  /** Where it crossed the goal: 0 left, 1 centre, 2 right, seen from the
      pitch. Null unless it was on target. */
  third: number | null;
  /** The chain's index into `sequences.index`, as on every map row. */
  s: number | null;
}

/** One typical pass of the season (`src/export/pass_groups.py`): the mean
    start -> mean end of its members, in metres, and the season count. */
export interface PassGroup {
  x: number;
  y: number;
  end_x: number;
  end_y: number;
  n: number;
}

/**
 * Season pass groups of one kind (WEB_DATA §9, 12 Nov 2026). `of[i]` belongs
 * to `maps.passes[i]`: the index of its shown group, -1 when it was grouped
 * into a group not shown, null when not eligible (a restart; not progressive).
 * Null kind: fewer open-play passes than `min_passes`.
 */
export interface PassGroupSet {
  min_passes: number;
  groups: PassGroup[];
  of: (number | null)[];
}

/**
 * A shot on target a goalkeeper faced: `[goal_mouth_y, goal_mouth_z, third,
 * saved 0|1, kind, m, minute, shooter]`; `third` as on `PlayerShot`, `kind`
 * indexes `faced_kinds`.
 */
export type FacedRow = [number, number, number, number, number, number, number | null, string | null];

/** `[goals, shots on target]` for left, centre and right. */
export type GoalThirds = [number, number][];
/** How the goal view reads the shots; `first` is first touch with the foot. */
export type GoalKind = "all" | "foot" | "head" | "first";

/** The goal view (WEB_DATA §9.y): Opta's goalmouth, no penalties. */
export interface GoalMap {
  league: Record<GoalKind, GoalThirds>;
  faced_kinds: string[];
  /** Goalkeepers only. */
  faced: FacedRow[] | null;
}

/** Every row uncapped; the site applies `caps` after the match filter. */
export interface PlayerMaps {
  caps: { passes: number; progressive: number };
  passes: PassRow[];
  pass_groups: { top: number; passes: PassGroupSet | null; progressive: PassGroupSet | null };
  carries: CarryRow[];
  /** The heat map's source; `touches` are the same events one by one. */
  touch_zones: ZoneRow[];
  /** Event-type keys (`ball_recovery`) a `TouchRow`'s `t` points into. */
  touch_types: string[];
  touches: TouchRow[];
  reception_zones: ZoneRow[];
  receptions: ReceptionRow[];
  shots: PlayerShot[];
  goal: GoalMap;
  defence: DefenceRow[];
}

export interface PercentileMetric {
  key: string;
  value: number | null;
  /** Null = shown without a bar: not ranked for this role, or under its floor. */
  percentile: number | null;
  /** Against the peers, when ranked (1 Jan 2027): `z`, the distance to their mean in
      standard deviations, positive = better; `mean`, as `value` reads; and the
      peers' mean minutes. */
  versus?: { z: number; mean: number; minutes: number };
  /** Direction is already applied to `percentile` and `versus.z`; this only marks the row. */
  higher_is_better: boolean;
  scale: "raw" | "pct";
  decimals: 0 | 1 | 2 | 3;
  /** "value / out_of" rows (penalties saved of faced). */
  out_of?: number | null;
}

export interface PlayerPercentiles {
  eligible: boolean;
  role: string;
  /** The role, or the pooled set it ranks in (FB, MID). */
  peer_group: string;
  peer_n: number | null;
  pooled_fb: boolean;
  pooled_am: boolean;
  min_minutes: number;
  /** Empty when not eligible. */
  cards: { key: string; metrics: PercentileMetric[] }[];
}

/** Minutes in one position group (`CB`, `LB`, `W`...); `pct` of all his minutes. */
export interface PositionShare {
  group: string;
  minutes: number;
  pct: number;
}

/**
 * How his minutes split by position (WEB_DATA §9.z, `src/export/positions.py`).
 * `main` is the group that decides his peers; `second` is null under 20 % of
 * his minutes; `as_second` is null under 15 % of the club's.
 */
export interface PlayerPositions {
  main: PositionShare;
  second: PositionShare | null;
  /** Everything outside `main`: the percentile cards count these too. */
  other_minutes: number;
  /** Per 90 in the second position alone, beside La Liga's average there. */
  as_second: {
    matches: number;
    metrics: { key: string; value: number; league: number; decimals: 0 | 1 | 2 | 3 }[];
  } | null;
}

/**
 * One chain the player was in: `[m, sequence_id, xt, danger, ends_in_shot 0|1,
 * passes, danger_pct]`; `danger_pct` is the share of La Liga's plays of the
 * season with less danger (at most 99.9). The page ranks these for the selected matches; the chain itself
 * is drawn from its match file (`MatchSequence`), which carries the same
 * `sequence_id` because both come out of one export run.
 */
export type SequenceIndexRow = [number, string, number | null, number | null, number, number | null, number | null];

/** A match file's sequence (WEB_DATA §7.3), plus the match it belongs to. */
export type PlayerSequenceEntry = Omit<MatchSequence, "rank"> & { match_id: number };

export interface PlayerSequences {
  min_events: number;
  /** How many chains the list shows (10). */
  top: number;
  /** What the summary compares with: La Liga's plays of the season. */
  league: { sequences: number; shot_share: number; very_dangerous_from: number };
  /** Every chain with the player and `min_events`+ events. */
  index: SequenceIndexRow[];
  /** The season top lists by xT and by danger, in full: no fetch by default. */
  entries: PlayerSequenceEntry[];
}

export interface PlayerFile extends Envelope {
  team: { slug: string; team_id: number; short_name: string; abbr: string };
  season: {
    slug: string;
    label: string;
    competition_name: string;
    /** The club's last matchday played: "HASTA J7". */
    through_matchday: number | null;
  };
  /** Season figures. */
  player: PlayerBio;
  matches: PlayerMatch[];
  kpis: PlayerKpi[];
  maps: PlayerMaps;
  /** Null only for a player with no role (never happens for a squad row). */
  percentiles: PlayerPercentiles | null;
  positions: PlayerPositions;
  sequences: PlayerSequences;
}

/* ==========================================================================
 * teams/{team}/vaep.json and model/vaep.json  (WEB_DATA.md §10b)
 * ======================================================================== */

export type VaepFamily =
  | "pass" | "cross" | "carry" | "take_on" | "touch" | "set_piece" | "restart" | "shot"
  | "tackle" | "interception" | "clearance" | "keeper" | "foul" | "deflection";

export type VaepDelivery = "corner" | "corner_short" | "free_kick";

/** Losses: how many, the scoring chance given up, the danger opened. */
export type VaepLoss = [n: number, chance: number, risk: number];

/** Own plays by tipo de jugada, and the VAEP of their actions, shots left out. */
export interface VaepPlayTypes {
  n: number[];
  v: number[];
}

/** Thirty figures per key, in `ZONE_IDS` order. `play_*` leave the goalkeeper out. */
export interface VaepZones {
  play_n: number[];
  play_v: number[];
  defend_n: number[];
  defend_v: number[];
  loss_n: number[];
  loss_chance: number[];
  loss_risk: number[];
}

export interface VaepMatch {
  match_id: number;
  matchday: number;
  is_home: boolean;
  /** VAEP and actions per family, in `families` order. */
  f: number[];
  fn: number[];
  loss: VaepLoss;
  types: VaepPlayTypes;
  zones: VaepZones;
  takers: [playerId: number, type: VaepDelivery, n: number, vaep: number][];
}

export interface VaepClub {
  abbr: string;
  name: string;
  color: string;
  crest: string | null;
  matches: number;
  f: number[];
  fn: number[];
  loss: VaepLoss;
  /** VAEP of the "play" actions (`play_v`) that start in the final third. */
  f3: number;
  types: VaepPlayTypes;
}

export interface TeamVaep extends Envelope {
  families: VaepFamily[];
  /** The order of every array in `types`: tipos de jugada (GOLD_PLAYS §3). */
  play_types: string[];
  seasons: Record<string, {
    matches: VaepMatch[];
    league: VaepClub[];
    delivery_means: Record<VaepDelivery, number>;
  }>;
  /** player_id -> surname. */
  takers: Record<string, string>;
}

/** One action of the move on /metodologia, with the model's two answers. */
export interface AnatomyAction {
  kind: "pass" | "cross" | "carry" | "take_on" | "shot" | "clearance" | "other";
  type: string;
  minute: number;
  second: number;
  x: number;
  y: number;
  end_x: number | null;
  end_y: number | null;
  surname: string | null;
  outcome: "success" | "fail";
  /** After the action, from the acting club's side. 0 to 1. */
  p_score: number;
  p_concede: number;
  vaep: number;
  xt: number | null;
}

export interface VaepModel extends Envelope {
  coverage: { matches: number; events: number; valued_actions: number };
  training: {
    matches: number;
    actions: number;
    matches_fitted: number;
    features: number;
    state_actions: number;
    horizon_actions: number;
    calibration_matches: number;
  };
  tests: {
    matches: number;
    actions: number;
    auc_score: number;
    auc_score_previous: number;
    auc_concede: number;
    calibration_score: number;
    calibration_concede: number;
    failed_pass_negative_pct: number;
    interception_positive_pct: number;
  };
  check: {
    season: string;
    season_label: string;
    matches: number;
    clubs: { abbr: string; name: string; color: string; crest: string | null; points: number; net: number }[];
    corr_points: { vaep: number; xg: number; xt: number };
    corr_vaep_xg: number;
  };
  anatomy: {
    match_id: number;
    season: string;
    matchday: number;
    opponent: string;
    is_home: boolean;
    actions: AnatomyAction[];
  };
}

/* --------------------------------------------------------------------------
 * §10c teams/{team}/lab.json and teams/{team}/{season}/lab-set-pieces.json
 *
 * `LabTotals` is a bag of ADDITIVE ingredients (counts, sums, histogram bins,
 * never a rate), built by src/export/lab_totals.py: the lab adds the bags of
 * a sample and forms every ratio from the sums.
 * ------------------------------------------------------------------------ */

/**
 * Block 1.7, the phase Sankey: counts of open-play possessions with 3+
 * actions (the style filter), by link. A possession's tempo in a third is
 * that of its FIRST zone × tempo segment there, so a ball played back to an
 * earlier third is not a second visit and every path runs left to right.
 * Rows of a `…To` table are the tempo it comes from (0 asentada, 1 rápida);
 * columns are where it goes: [asentada, rápida, ends in this third] into the
 * next third, or [shot, no shot] out of the final third.
 */
export interface LabPhaseFlow {
  /** Starts in its own third, then: */
  ownTo: number[][];
  /** Starts in the middle third (a regain, mostly): [asentada, rápida] there. */
  midStart: number[];
  midTo: number[][];
  /** Starts in the final third: [asentada, rápida] there. */
  finalStart: number[];
  finalTo: number[][];
}

interface LabStateBase {
  min: number;
  xg: number;
  xga: number;
  shots: number;
  possSec: number;
  clockSec: number;
  tiltF: number;
  tiltA: number;
  ppdaP: number;
  ppdaA: number;
  lineSum: number;
  lineN: number;
  dirM: number;
  dirSec: number;
}

/** What a club did did while at one scoreline (chapter Marcador). All of it adds. */
export interface LabStateTotals extends LabStateBase {
  /** Block 5.7: possessions of 3+ actions, the sum of their start x, and those reaching the final third. */
  seqN: number;
  startXSum: number;
  f3N: number;
  /** Block 5.7: passes in possessions of 3+ actions, and those of 30 m or longer. */
  passN: number;
  longN: number;
  /** Block 5.10: shots by tipo de jugada, `PLAY_TYPES` order; over the three states they sum to `playTypeShots`. */
  playShots: number[];
  /** Block 5.11: `zDef` and `zRecov` cut by state; zone by zone the three states sum to the whole. */
  zDef: number[];
  zRecov: number[];
  clearances: number;
}

/** Everything a match contributes to a sample. All of it adds. */
export interface LabTotals {
  matches: number;
  minutes: number;
  pts: number;
  xp: number;
  gf: number;
  ga: number;
  xg: number;
  xga: number;
  wins: number;
  draws: number;
  losses: number;
  homeM: number;
  homePts: number;
  homeXgd: number;
  awayM: number;
  awayPts: number;
  awayXgd: number;
  possSec: number;
  oppPossSec: number;
  passes: number;
  passesCompleted: number;
  len: { short: number; medium: number; long: number };
  dir: { forward: number; sideways: number; backward: number };
  lenBins: number[];
  /** Completed passes by length / direction bucket (block 1.2's accuracy bars). */
  lenCompleted: { short: number; medium: number; long: number };
  dirCompleted: { forward: number; sideways: number; backward: number };
  switches: number;
  prog: number;
  crosses: number;
  opPoss: number;
  opPasses: number;
  f3Touches: number;
  f3TouchesOpp: number;
  seqDistance: number;
  seqProgression: number;
  directProgM: number;
  directSec: number;
  regainShotBins: number[];
  boxSecBins: number[];
  entries: { short: number; long: number; carry: number };
  entriesShot: number;
  entriesXg: number;
  entryCh: number[];
  entryChShot: number[];
  /** Entries whose possession ends in a shot, by the action that entered. */
  entriesShotBy: { short: number; long: number; carry: number };
  boxEntries: { pass: number; cross: number; carry: number };
  boxEntriesShot: { pass: number; cross: number; carry: number };
  /** Touches in the rival's box, as in `gold.team_match_stats.touches_in_box`. */
  boxTouches: number;
  /** Own errors Opta marks as leading to [a shot, a goal]: one or the other. */
  errors: number[];
  /** Open-play possessions (any length) and those with a direct-long-play phase. */
  opSeqs: number;
  directLongSeqs: number;
  /** Goal kicks, and those ending before x = 35 m. */
  goalKicks: number;
  goalKicksShort: number;
  buildup: { starts: number; mid: number; final: number; shot: number };
  /** Block 1.7: the links of the phase Sankey (fases del juego). */
  flow: LabPhaseFlow;
  /** The same possessions: those that settle in no third, and how many of them end in a shot. */
  unsettled: { n: number; shot: number };
  /** The same, by route: 9 · own + 3 · middle + final third, 0 settled, 1 fast, 2 not visited. */
  routes: number[];
  /** Block 1.15: seconds of possession in each zone × tempo phase, `PHASE_GRID` order. */
  phaseSec: number[];
  /**
   * Block 1.15, second grid: per phase (`PHASE_GRID` order) the possessions
   * that pass through it (their first visit to that third, as in the
   * Sankey), those that end in a shot, and the xG of those shots. A
   * possession counts in every phase it passes through.
   */
  phaseVia: { n: number[]; shot: number[]; xg: number[] };
  buildMidCh: number[];
  buildF3Ch: number[];
  playTypeShots: number[];
  playTypeXg: number[];
  oppPlayTypeShots: number[];
  oppPlayTypeXg: number[];
  ppdaPasses: number;
  ppdaActs: number;
  lineSum: number;
  lineN: number;
  cbBins: number[];
  offsideSum: number;
  offsideN: number;
  highTO: number;
  highTOShots: number;
  shotsAg: number;
  boxEntriesAg: number;
  /** The rival's possessions from its own third, and those that never leave it. */
  oppBuildup: { starts: number; stopped: number };
  aerialW: number;
  aerialL: number;
  tackles: number;
  tacklesW: number;
  clearances: number;
  counters: number;
  counterXg: number;
  highTrans: number;
  turnovers: number;
  regainBins: number[];
  oppXgAfterLoss: number;
  regains: number;
  regainsForward: number;
  regainOutcome: { shot: number; entry: number; kept: number; lost: number };
  /** Per `SP_TYPES` (lib/lab/data.ts): [taken, shots, xg, goals, conceded, shots against, xg against, goals against]. */
  sp: number[][];
  /** The corners taken, then the corners faced: the counts of `CORNER_COUNTS` (lib/lab/data.ts). */
  corners: number[][];
  spSecondXg: number;
  zPass: number[];
  /** zPass split by length (short, medium, long) and direction (forward, sideways, backward); each set sums to zPass zone by zone. */
  zPassLen: number[][];
  zPassDir: number[][];
  /** Progressive passes by origin zone (a subset of zPass). */
  zPassProg: number[];
  zRecov: number[];
  /** Defensive actions (broad set: tackle, interception, clearance, blocked pass, recovery) by zone. Zones 1-3 (first strip, channels 1-3) are exactly the own box. */
  zDef: number[];
  /** Won possessions whose first pass is 30 m or longer. */
  regainsLong: number;
  /** Open-play losses won back within 5 m of the loss point and 10 s. */
  lossesNear: number;
  zLoss: number[];
  st: Record<"w" | "d" | "l", LabStateTotals>;
  led: number;
  leadKept: number;
  trailed: number;
  recovered: number;
  ptsDroppedWinning: number;
  ptsGainedLosing: number;
  leadMinutes: number;
  leadSpells: number;
  minAdv: number;
  minDis: number;
  xgdAdv: number;
  xgdDis: number;
  goalBandsF: number[];
  goalBandsA: number[];
  xgBandsF: number[];
  xgBandsA: number[];
}

/**
 * One match's pass network by formation slot, never by player: the starting
 * eleven's mean touch position (team frame, low y = right flank), touches,
 * and passes between each of the 55 pairs of slots, both directions summed
 * ([1,2], [1,3] … [10,11]; the receiver is inferred, gold.pass_receptions).
 */
export interface LabNetwork {
  /** Opta's formation code, a key of `TeamLab.formations`. */
  formation: string;
  x: number[];
  y: number[];
  touches: number[];
  pairs: number[];
  /** Starters who did not start the club's previous match of the season; null on its first. */
  changes: number | null;
}

export type LabSetPieceType = "corner" | "free_kick" | "direct_free_kick" | "throw_in" | "penalty";

/**
 * One set-piece play (`gold.plays`), either side's. xG, shots and goals are
 * the whole play's, until the opponent has the ball, so its segunda jugada is
 * in. Not additive, so it lives beside `t`; it agrees with `t.sp`.
 */
export interface LabSetPiece {
  id: string;
  type: LabSetPieceType;
  /** Taken by the team (`true`) or against it. */
  f: boolean;
  minute: number;
  second: number;
  taker: string | null;
  /** First team-mate on the ball after it; null when the opponent got there first. */
  contact: string | null;
  shots: number;
  xg: number;
  goals: number;
  /** Corners only: which corner, from the taking team's view. */
  side?: "left" | "right";
  /** Corners only: Opta Q223 (in) / Q224 (out); null when untagged. */
  swing?: "in" | "out" | null;
  /** Corners only: where the delivery ended, in the taking team's frame. */
  end?: [number, number];
}

/** One shot of the club (own goals are not shots): blocks 1.14 and 4.8. */
export interface LabShot {
  /** `gold.plays.play_id`: its chain is in `lab-set-pieces.json` or `lab-open-plays.json`, by `type`. */
  play: string;
  /** The tipo de jugada of the play. */
  type: string;
  minute: number;
  player_id: number;
  name: string;
  x: number;
  y: number;
  xg: number;
  outcome: string;
  body_part: string;
}

/** A rival's own goal, on block 1.14's map only: no shot, no xG, no goal scored. */
export interface LabOwnGoal {
  /** The club's play that forced it, as in `LabShot`. */
  play: string;
  type: string;
  minute: number;
  name: string;
  /** In the club's attacking frame. */
  x: number;
  y: number;
}

/** One counter-attack of the club (`play_type`), block 3.4. */
export interface LabCounter {
  id: string;
  minute: number;
  second: number;
  /** Who is on the ball first and last. */
  starter: string | null;
  finisher: string | null;
  duration: number;
  shots: number;
  xg: number;
  goals: number;
  xt: number;
}

/** Aerial duels in the rival's box from the club's own delivered set pieces, block 4.8. */
export interface LabAerials {
  player_id: number;
  name: string;
  won: number;
  total: number;
}

export interface LabMatchRow {
  match_id: number;
  matchday: number;
  date: string;
  is_home: boolean;
  opponent: string;
  opponent_abbr: string;
  /** Minute of each goal, as printed (first-half stoppage held at 45); `f` = for the team. */
  goals: { m: number; f: boolean }[];
  net: LabNetwork;
  set_pieces: LabSetPiece[];
  shots: LabShot[];
  own_goals: LabOwnGoal[];
  counters: LabCounter[];
  aerials: LabAerials[];
  /** Completed open-play passes by pair of zones, flat: from, to, passes, from, to, passes… */
  flows: number[];
  t: LabTotals;
}

export interface LabClub {
  abbr: string;
  name: string;
  crest: string | null;
  /** The club's whole season. */
  t: LabTotals;
}

export interface LabLeague {
  clubs: LabClub[];
  /** Two per match: what the two counts below are over. */
  team_matches: number;
  /** Per minute 0-90, the matches in which one side is ahead. */
  ahead_at: number[];
  /** Results of the club that scores first. */
  first_goal: Record<"w" | "d" | "l", number>;
  /** `LabMatchRow.flows` over every club and match of the season. */
  flows: number[];
}

export interface LabCalendarPoint {
  season: string;
  matchday: number;
}

export interface TeamLab extends Envelope {
  seasons: Record<string, {
    label: string;
    complete: boolean;
    /** In the order they were played. */
    matches: LabMatchRow[];
    league: LabLeague;
  }>;
  /** Opta formation code -> how it is written, and the position of slots 1-11. */
  formations: Record<string, { label: string; slots: string[] }>;
  /** Hand-written stretches of the calendar (config.LAB_PERIODS); may be empty. */
  periods: { label: string; from: LabCalendarPoint; to: LabCalendarPoint }[];
}

/**
 * The sums a ranked metric may read: what `league/{season}/lab-matches.json`
 * ships per club and match (`st` with `STATE_RANK_KEYS` only; `VENUE_KEYS` are
 * formed from the rest and `home`, in lib/lab/reference.ts). Mirrors RANK_KEYS in
 * src/export/lab_totals.py; `LabMetric.get` takes `LabRankTotals`, so a metric
 * that reads anything else does not compile.
 */
export const RANK_KEYS = [
  "matches", "pts", "xp", "gf", "ga", "xg", "xga", "possSec", "oppPossSec",
  "passes", "passesCompleted", "len", "lenBins", "switches", "prog", "crosses",
  "opPoss", "opPasses", "f3Touches", "f3TouchesOpp", "seqDistance", "seqProgression",
  "directProgM", "directSec", "regainShotBins", "boxSecBins", "entries", "entriesShot",
  "entriesXg", "entryCh", "boxEntries", "boxTouches", "errors", "opSeqs", "directLongSeqs", "goalKicks",
  "goalKicksShort", "buildup", "flow", "unsettled", "phaseSec", "phaseVia",
  "playTypeShots", "playTypeXg", "ppdaPasses", "ppdaActs",
  "lineSum", "lineN", "cbBins", "highTO", "highTOShots", "shotsAg", "boxEntriesAg",
  "oppBuildup", "aerialW", "aerialL", "tackles", "tacklesW", "clearances", "counters",
  "counterXg", "highTrans", "turnovers", "regainBins", "oppXgAfterLoss", "regains",
  "regainsForward", "regainsLong", "regainOutcome", "lossesNear", "sp", "corners", "spSecondXg",
  "zDef", "led", "leadKept", "trailed", "recovered", "ptsDroppedWinning",
  "ptsGainedLosing", "leadMinutes", "leadSpells",
] as const satisfies readonly (keyof LabTotals)[];

/** Of each scoreline, what block 5.7's zones read. Mirrors STATE_RANK_KEYS in src/export/lab_totals.py. */
export const STATE_RANK_KEYS = [
  "min", "xg", "xga", "shots", "seqN", "startXSum", "f3N", "passN", "longN", "lineSum", "lineN",
] as const satisfies readonly (keyof LabStateTotals)[];

/** The sums at home and away: block 0.6. */
export const VENUE_KEYS = ["homeM", "homePts", "homeXgd", "awayM", "awayPts", "awayXgd"] as const satisfies readonly (keyof LabTotals)[];

export type LabRankTotals = Pick<LabTotals, (typeof RANK_KEYS)[number] | (typeof VENUE_KEYS)[number]> & {
  st: Record<"w" | "d" | "l", Pick<LabStateTotals, (typeof STATE_RANK_KEYS)[number]>>;
};

/** Whose row each index of a league match-by-match file is. */
interface LeagueRows extends Envelope {
  /** Abbreviations, in table order. */
  clubs: string[];
  /** Per row: index into `clubs`, matchday, and 1 at home. */
  club: number[];
  matchday: number[];
  home: number[];
}

/** One array per sum (rows first), nested as in `LabTotals`. */
export type LabColumns = unknown[] | { [key: string]: LabColumns };

/** `league/{season}/lab-matches.json`: every club's sums, match by match. */
export interface LabLeagueMatches extends LeagueRows {
  t: { [key: string]: LabColumns };
}

/** `league/{season}/vaep-matches.json`: the same rows, in the shape of `VaepClub`. */
export interface VaepLeagueMatches extends LeagueRows {
  f: number[][];
  fn: number[][];
  loss: number[][];
  f3: number[];
  types: { n: number[][]; v: number[][] };
}

/** A drawn play of `lab-set-pieces.json` or `lab-open-plays.json`. */
export interface LabChain {
  /** Open plays only: a set piece starts as its type says. */
  start_kind?: string | null;
  outcome: string;
  end_action: string | null;
  duration: number;
  xt: number;
  danger: number | null;
  actions: MatchSequence["actions"];
}

export interface LabChains extends Envelope {
  chains: Record<string, LabChain>;
}
