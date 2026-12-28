/**
 * file.ts — reads the league's plays (`league/{season}/plays.bin` + `.json`,
 * WEB_DATA §10) into typed arrays the matcher can scan.
 *
 * The .bin is gzip (a host does not compress an unknown type) of one byte
 * column after another: first one value per play, then one per action. Its
 * layout ships in the .json and is checked here, so a stale pair fails
 * instead of drawing nonsense.
 */

export const BIN_VERSION = 1;

const PLAY_COLUMNS = ["actions", "club", "type", "outcome", "flags", "phases_lo", "phases_hi", "xg_lo", "xg_hi", "shots", "goals"];
const ACTION_COLUMNS = ["start", "end", "tags"];

export interface LabClub {
  team_id: number;
  name: string;
  abbr: string;
  color: string;
  crest: string | null;
  matches_home: number;
  matches_away: number;
  /** Minutes by `{home|away}_{losing|drawing|winning}`. */
  minutes: Record<string, number>;
}

export interface LeaguePlaysMeta {
  schema_version: number;
  bin_version: number;
  season: { slug: string; label: string };
  plays: number;
  actions: number;
  play_columns: string[];
  action_columns: string[];
  xg_scale: number;
  /** Position = the code in the .bin. */
  types: string[];
  outcomes: string[];
  phases: string[];
  kinds: string[];
  tags: string[];
  states: string[];
  clubs: LabClub[];
}

/** The published club's plays, in the order of its rows in the .bin. */
export interface OwnPlays {
  schema_version: number;
  team: { slug: string; team_id: number };
  matches: { match_id: number; matchday: number; opponent_abbr: string; opponent: string; is_home: boolean }[];
  players: { player_id: number; name: string }[];
  /** `row` names the positions. */
  plays: OwnPlayRow[];
}

export type OwnPlayRow = [
  match: number, period: number, minute: number, second: number, duration_s: number, events: number,
  xt: number, danger: number | null, players: number[], finisher: number | null, sequence_ids: string[],
];

export interface LeaguePlays {
  meta: LeaguePlaysMeta;
  n: number;
  /** First action of play i; `offset[n]` is the end. */
  offset: Uint32Array;
  club: Uint8Array;
  type: Uint8Array;
  outcome: Uint8Array;
  flags: Uint8Array;
  phases: Uint16Array;
  /** Chance the play scored at least once, 0-1 (`gold.plays.xg_play`). */
  xg: Float32Array;
  shots: Uint8Array;
  goals: Uint8Array;
  start: Uint8Array;
  end: Uint8Array;
  tags: Uint8Array;
}

const same = (a: string[], b: string[]) => a.length === b.length && a.every((v, i) => v === b[i]);

export function parsePlays(meta: LeaguePlaysMeta, bytes: Uint8Array): LeaguePlays {
  const { plays: n, actions: m } = meta;
  if (meta.bin_version !== BIN_VERSION || !same(meta.play_columns, PLAY_COLUMNS) || !same(meta.action_columns, ACTION_COLUMNS)) {
    throw new Error("plays.json describes another layout: run python -m src.export --only plays,match");
  }
  if (bytes.length !== n * PLAY_COLUMNS.length + m * ACTION_COLUMNS.length) {
    throw new Error("plays.bin and plays.json are from different runs");
  }
  const play = (name: string) => bytes.subarray(PLAY_COLUMNS.indexOf(name) * n, (PLAY_COLUMNS.indexOf(name) + 1) * n);
  const base = PLAY_COLUMNS.length * n;
  const action = (i: number) => bytes.subarray(base + i * m, base + (i + 1) * m);

  const offset = new Uint32Array(n + 1);
  const phases = new Uint16Array(n);
  const xg = new Float32Array(n);
  const count = play("actions");
  const [pl, ph, xl, xh] = ["phases_lo", "phases_hi", "xg_lo", "xg_hi"].map(play);
  for (let i = 0; i < n; i++) {
    offset[i + 1] = offset[i] + count[i];
    phases[i] = pl[i] + ph[i] * 256;
    xg[i] = (xl[i] + xh[i] * 256) / meta.xg_scale;
  }
  if (offset[n] !== m) throw new Error("plays.bin: the action counts do not add up");
  return {
    meta, n, offset, phases, xg,
    club: play("club"), type: play("type"), outcome: play("outcome"), flags: play("flags"),
    shots: play("shots"), goals: play("goals"),
    start: action(0), end: action(1), tags: action(2),
  };
}

async function get(url: string): Promise<Response> {
  const r = await fetch(url);
  if (!r.ok) throw new Error(`${url}: ${r.status}`);
  return r;
}

export async function loadSeason(team: string, season: string): Promise<{ league: LeaguePlays; own: OwnPlays }> {
  const [meta, packed, own] = await Promise.all([
    get(`/data/league/${season}/plays.json`).then((r) => r.json() as Promise<LeaguePlaysMeta>),
    get(`/data/league/${season}/plays.bin`).then((r) => r.arrayBuffer()),
    get(`/data/teams/${team}/${season}/plays.json`).then((r) => r.json() as Promise<OwnPlays>),
  ]);
  const plain = await new Response(new Blob([packed]).stream().pipeThrough(new DecompressionStream("gzip"))).arrayBuffer();
  const league = parsePlays(meta, new Uint8Array(plain));
  const club = meta.clubs.findIndex((c) => c.team_id === own.team.team_id);
  if (league.club.reduce((s, c) => s + (c === club ? 1 : 0), 0) !== own.plays.length) {
    throw new Error("the club's plays.json and plays.bin are from different runs");
  }
  return { league, own };
}
