/**
 * routes.ts — every URL the site can produce, in one place.
 *
 * The routes are Spanish and carry the team slug (WEB_PLAN.md §4), so that
 * adding a second club later is adding a slug, not adding a route. Nothing
 * builds a path with string concatenation at the call site; if a route name
 * changes, it changes here and TypeScript finds every caller.
 *
 * `ready: false` on a nav item means the page has not been built yet
 * (WEB_PLAN.md phases 5a/5b). The masthead renders those as inert text rather
 * than links — a static export has no 404 handler worth the name, and a nav
 * that links to nothing is worse than a nav that says "pronto".
 */

export const routes = {
  home: () => "/",
  /**
   * The Laboratorio and its tools (md/DATA_LAB.md §8). No season in the URL:
   * the reader chooses the seasons inside. Under /demo until 29 Dec 2026.
   */
  lab: (team: string) => `/${team}/laboratorio`,
  labTeam: (team: string) => `/${team}/laboratorio/equipo`,
  /** `preset` opens one of the ready-made comparisons (`ComparisonKey`, lib/lab/data.ts). */
  labCompare: (team: string, preset?: string) =>
    `/${team}/laboratorio/comparar${preset ? `?comparar=${preset}` : ""}`,
  /** Screen 04, the sequence lab (md/SEQUENCE_LAB.md). */
  labSequences: (team: string) => `/${team}/laboratorio/secuencias`,
  /** The landing for a chosen season; `/` is the home season's. */
  landing: (team: string, season: string) => `/${team}/inicio/${season}`,
  /** Screen 01 — season overview. Phase 5a. */
  season: (team: string, season: string) => `/${team}/temporada/${season}`,
  /** The plain match list that links to the match pages. Phase 5a. */
  matches: (team: string, season: string) => `/${team}/partidos/${season}`,
  /** Screen 02 — match analysis. Phase 5a. */
  match: (team: string, matchId: number) => `/${team}/partido/${matchId}`,
  /**
   * The Plantilla tab: screen 03 opened on the first player of the squad
   * (GK first), with the player picker to move on. The sortable squad table
   * of WEB_PLAN phase 5b is not built.
   */
  squad: (team: string, season: string) => `/${team}/plantilla/${season}`,
  /**
   * Screen 03 — player profile. A season page: percentiles are season-scoped
   * (README-PLAYER open decision 1). `query` is the `?vista=&partidos=` the
   * picker carries so the map mode and the match filter stay sticky from one
   * player to the next (`lib/vista.ts`).
   */
  player: (team: string, season: string, playerId: number, query = "") =>
    `/${team}/jugador/${season}/${playerId}/${query}`,
  /** What the metrics mean, and where the data comes from. */
  methodology: () => "/metodologia",
} as const;

/** What the lab's two work pages fetch: the club's sums and its VAEP (WEB_DATA §10b, §10c). */
export const labFiles = (team: string) => [`/data/teams/${team}/lab.json`, `/data/teams/${team}/vaep.json`] as const;

/** One entry in the masthead nav. */
export interface NavItem {
  key: string;
  /** Spanish label; the copy itself lives in `lib/labels.ts`. */
  label: string;
  /** Built from the current team and season. */
  href: (team: string, season: string) => string;
  /** False until the page exists. Flip it in the PR that adds the page. */
  ready: boolean;
  /** One page for every season: the nav's season menu then opens Temporada. */
  seasonless?: true;
}

export const NAV_ITEMS: NavItem[] = [
  { key: "season", label: "Temporada", href: routes.season, ready: true },
  { key: "matches", label: "Partidos", href: routes.matches, ready: true },
  { key: "squad", label: "Plantilla", href: routes.squad, ready: true },
  { key: "lab", label: "Laboratorio", href: routes.lab, ready: true, seasonless: true },
  {
    key: "methodology",
    label: "Metodología",
    href: () => routes.methodology(),
    ready: true,
    seasonless: true,
  },
];

/** Height in px of the docked nav (`PillNav docked`): the top padding of the
    pages that use it and the offset of anything sticky beneath it. */
export const DOCKED_NAV_HEIGHT = 56;
