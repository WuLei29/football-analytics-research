/**
 * levels.ts — the site as five numbered levels: Temporada → Partido → Jugador
 * → Laboratorio → Método.
 *
 * One list for the landing's index (`DepthIndex`) and for the exits at the
 * foot of every page (`Exits`), so they cannot drift. Until 29 Dec 2026 each
 * page typed its own copy, with "Secuencia" as the third level; the author
 * made the Laboratorio the point of the site, and the possessions stay where
 * they are read: inside a match, a player and the lab.
 */

import type { ExitRow } from "@/components/shell/Exits";
import type { Squad } from "@/lib/data/types";

import { landing } from "./labels";
import { routes } from "./routes";

export function siteLevels(
  team: { slug: string; seasons: { slug: string; matches_played: number }[] },
  season: string,
  squad: Pick<Squad, "players"> | null,
): ExitRow[] {
  const { season: s, match, player, lab, method } = landing.chapters;
  const played = (team.seasons.find((x) => x.slug === season)?.matches_played ?? 0) > 0;
  return [
    { key: "season", title: s.title, dek: s.dek(team.seasons.length), href: routes.season(team.slug, season) },
    { key: "match", title: match.title, dek: match.dek, href: played ? routes.matches(team.slug, season) : null },
    { key: "player", title: player.title, dek: player.dek(squad?.players.length ?? 0), href: squad ? routes.squad(team.slug, season) : null },
    { key: "lab", title: lab.title, dek: lab.dek, href: routes.lab(team.slug) },
    { key: "method", title: method.title, dek: method.dek, href: routes.methodology() },
  ];
}
