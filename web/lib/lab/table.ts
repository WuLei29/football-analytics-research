/**
 * table.ts — the league table of a sample's own matches (block 0.2, md/DATA_LAB.md §9.8).
 *
 * Every club over the sample's matchdays and venue: Sarabia's J12-J17 gives the
 * table of those six matchdays, a sample at home the table of home matches.
 * Whatever the reader compares with (`Against`): this one describes the
 * stretch, it judges nothing. One table per season, because two seasons do not
 * hold the same clubs. Hand-picked matches share no matchdays with anyone, so
 * they show the whole season.
 *
 * A whole season comes from lab.json, already in the official order. A stretch
 * is added up from `lab-matches.json` and ordered by points, goal difference
 * and goals for (no head-to-head, which a stretch cannot have).
 */

import type { LabLeagueMatches } from "@/lib/data/types";

import { resolveSample, type Lab, type SampleSpec } from "./data";
import { isWhole, rowsOf, stretchOf, type Stretch } from "./reference";

export interface TableRow {
  abbr: string;
  name: string;
  crest: string | null;
  played: number;
  pts: number;
  xp: number;
  gd: number;
  xgd: number;
}

export interface TableSpec {
  /** Newest first. */
  seasons: string[];
  stretch: Stretch;
  /** Every match of the season: no file needed. */
  whole: boolean;
}

export function tableSpec(lab: Lab, spec: SampleSpec): TableSpec {
  const stretch = stretchOf(lab, spec, "same");
  const played = new Set(resolveSample(lab, spec).map((m) => m.season));
  return { seasons: stretch.seasons.filter((s) => played.has(s)).reverse(), stretch, whole: isWhole(stretch) };
}

export function wholeTable(lab: Lab, season: string): TableRow[] {
  return lab.file.seasons[season].league.clubs.map(({ abbr, name, crest, t }) => ({
    abbr, name, crest, played: t.matches, pts: t.pts, xp: t.xp, gd: t.gf - t.ga, xgd: t.xg - t.xga,
  }));
}

export function stretchTable(lab: Lab, season: string, stretch: Stretch, file: LabLeagueMatches): TableRow[] {
  const t = file.t as Record<"pts" | "xp" | "gf" | "ga" | "xg" | "xga", number[]>;
  const rows = rowsOf(file, season, stretch);
  return lab.file.seasons[season].league.clubs
    .map(({ abbr, name, crest }) => {
      const at = rows.get(abbr) ?? [];
      const sum = (key: keyof typeof t) => at.reduce((s, i) => s + t[key][i], 0);
      const gf = sum("gf");
      return { gf, row: { abbr, name, crest, played: at.length, pts: sum("pts"), xp: sum("xp"), gd: gf - sum("ga"), xgd: sum("xg") - sum("xga") } };
    })
    .sort((x, y) => y.row.pts - x.row.pts || y.row.gd - x.row.gd || y.gf - x.gf)
    .map(({ row }) => row);
}
