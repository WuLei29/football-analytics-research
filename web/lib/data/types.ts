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
export const SCHEMA_VERSION = 2;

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
  /** True where LOWER is better (fouls): the percentile is inverted. */
  invert: boolean;
}

/**
 * A metric's value and its percentile among the clubs of that season.
 * `p` is null when the clubs show no variance (the export's guard).
 */
export interface ProfileValue {
  v: number | null;
  p: number | null;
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
  /** Published team only — the design draws one network. */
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

/** One of the fourteen stat rows, in the design's order (§7.2). */
export interface MatchTotal {
  key: string;
  home: number | null;
  away: number | null;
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

/** The 12 x 8 surface of `xt.py`, non-zero cells only (§3.3). */
export interface MatchXtGrid {
  side: "home" | "away";
  cols: number;
  rows: number;
  cells: { cx: number; cy: number; xt: number }[];
}

/**
 * The same xT sum on the 30 zones of `gold.pitch_zones`, non-zero zones only.
 * This is what the page draws; `xt_grid` stays in the file for a reader who
 * wants the model's own grid.
 */
export interface MatchXtZones {
  side: "home" | "away";
  cells: { zone_id: number; value: number }[];
}

export interface MatchProgression {
  kind: "pass" | "carry";
  x: number;
  y: number;
  end_x: number;
  end_y: number;
  xt: number | null;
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
  actions: {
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
  }[];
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
  vaep: number | null;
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
  xt_grid: MatchXtGrid;
  xt_zones: MatchXtZones;
  progression: MatchProgression[];
  defence: MatchDefence;
  sequences: MatchSequence[];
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

/** One of the four headline KPIs of the profile card, in display order. */
export interface PlayerKpi {
  key: string;
  /** Display-scaled: a pct arrives as 64.2. Season value. */
  value: number | null;
  scale: "raw" | "pct";
  decimals: 0 | 1 | 2 | 3;
  /** Season totals only: the per-90 sub line. */
  per_90: number | null;
  /** Rank in the squad among players past the gate; on totals too since
      2 Nov 2026 (rank 1 earns the card's highlight). Null under a filter. */
  squad_rank: number | null;
  squad_n: number | null;
  formula: KpiFormula;
  /** A season total (per-90 sub line) rather than a rate. */
  total: boolean;
  /** Verdict cut-offs among the league peers of the role (2 Nov 2026): good
      from `good_from`, bad below `bad_below`, compared on `per_90` for a
      total and `value` for a rate. Null under the minutes gate. */
  band: KpiBand | null;
}

export interface KpiBand {
  on: "per_90" | "value";
  bad_below: number | null;
  good_from: number | null;
  peer_group: string;
  peer_n: number;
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
export type PassRow = [number, number, number, number, number, number, number | null, ...Tail];
export const PASS_FLAG = { completed: 1, progressive: 2, keyPass: 4, assist: 8 } as const;

/** A progressive carry: `[x, y, end_x, end_y, completed 0|1, m, xt, minute, s]`. */
export type CarryRow = [number, number, number, number, number, number, number | null, ...Tail];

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
  defence: DefenceRow[];
}

export interface PercentileMetric {
  key: string;
  value: number | null;
  /** Null = shown without a bar: not ranked for this role, or under its floor. */
  percentile: number | null;
  /** Direction is already applied to `percentile`; this only marks the row. */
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

/**
 * One chain the player was in: `[m, sequence_id, xt, vaep, ends_in_shot 0|1,
 * passes]`. The page ranks these for the selected matches; the chain itself
 * is drawn from its match file (`MatchSequence`), which carries the same
 * `sequence_id` because both come out of one export run.
 */
export type SequenceIndexRow = [number, string, number | null, number | null, number, number | null];

/** A match file's sequence (WEB_DATA §7.3), plus the match it belongs to. */
export type PlayerSequenceEntry = Omit<MatchSequence, "rank"> & { match_id: number };

export interface PlayerSequences {
  min_events: number;
  /** How many chains the list shows (10). */
  top: number;
  /** Every chain with the player and `min_events`+ events. */
  index: SequenceIndexRow[];
  /** The season top lists by xT and by VAEP, in full: no fetch by default. */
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

/** Thirty figures per key, in `ZONE_IDS` order. */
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
  /** VAEP and actions per family, in `families` order: own, then the rival's. */
  f: number[];
  fn: number[];
  a: number[];
  an: number[];
  loss: VaepLoss;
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
  a: number[];
  loss: VaepLoss;
}

export interface TeamVaep extends Envelope {
  families: VaepFamily[];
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
