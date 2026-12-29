/**
 * PillNav — the Pizarra world's navigation: one floating pill, fixed to the
 * top of the viewport, over the photo first and over the board as you scroll.
 *
 * Renders: the site name (a link home), the built sections from `NAV_ITEMS`,
 * and the season as a filled pill that opens the season menu. Under 840px (the
 * five sections need 775) the sections go behind a menu button at the right end
 * (`SectionMenu`, 29 Dec 2026).
 * Props: `team`, `season` (slug), `seasonLabel` ("2026/27"), `docked`, and `active`,
 *        the `NAV_ITEMS` key of the page it sits on, or `"home"` on the
 *        landing, which marks the site name (marked `aria-current`, team ink
 *        on the light-blue spot instead of slate).
 * Data:  `manifest.json`, for the club's seasons.
 *
 * `docked` (13 Nov 2026, the Laboratorio, at the author's request): the same
 * contents as a full-width bar fixed to the top edge instead of a floating
 * pill. A work page with menus and long controls lost too much to the pill,
 * which floats over whatever opens beneath it; the docked bar owns its strip
 * of the viewport and nothing scrolls under its middle. Pages that use it pad
 * their top by `DOCKED_NAV_HEIGHT`.
 *
 * The season menu keeps the reader on the same section (3 Nov 2026, replacing
 * the pills under the h1): the landing goes to that season's landing, and a
 * match or a player, which may not exist in the other season, to Partidos or
 * Plantilla, the sections `active` already names. The landing offers only
 * seasons with a match played. With one season to offer the pill stays a plain
 * link to its overview.
 *
 * Raised and frosted (revised 24 Oct 2026, at the author's request): an
 * opaque board-coloured pill vanished over the white board once the photo
 * scrolled away. Now it is white at 78% with a strong backdrop blur, a hairline
 * ring and the `float` shadow, so it reads as a separate object over the
 * photo, the board and the panels alike. It is one of only two raised things
 * in the world (the other: the season figures). A small team disc with a
 * drawn chalk play marks the site name. Sections that are not built (`ready: false`) are left out
 * rather than shown inert, unlike the handoff masthead: a pill has no room to
 * explain "pronto".
 */

import Link from "next/link";

import { getHomeSeason, getManifest, getTeam } from "@/lib/data/load";
import { landing, site } from "@/lib/labels";
import { DOCKED_NAV_HEIGHT, NAV_ITEMS, routes } from "@/lib/routes";

import { SeasonMenu } from "./SeasonMenu";
import { SectionMenu } from "./SectionMenu";

export async function PillNav({
  team,
  season,
  seasonLabel,
  active,
  docked = false,
}: {
  team: string;
  season: string;
  seasonLabel: string;
  active?: string;
  docked?: boolean;
}) {
  const manifest = await getManifest();
  const club = await getTeam(team);
  const home = await getHomeSeason(team);
  const onLanding = active === "home";
  // Laboratorio and Metodología are one page for every season: there the menu
  // opens the season itself.
  const section = NAV_ITEMS.find((item) => item.key === active);
  const sectionHref = section && !section.seasonless ? section.href : routes.season;

  const options = manifest.seasons
    .filter((s) => {
      const entry = club.seasons.find((t) => t.slug === s.slug);
      return entry && (!onLanding || entry.matches_played > 0);
    })
    .map((s) => ({
      slug: s.slug,
      label: s.slug.replace("-", "/"),
      current: s.slug === season,
      href: !onLanding
        ? sectionHref(team, s.slug)
        : s.slug === home.slug
          ? routes.home()
          : routes.landing(team, s.slug),
    }));

  const built = NAV_ITEMS.filter((item) => item.ready).map((item) => ({
    key: item.key,
    label: item.label,
    href: item.href(team, season),
    current: item.key === active,
  }));

  const contents = (
    <>
      <Link
        href={routes.home()}
        aria-current={onLanding ? "page" : undefined}
        className={`flex items-center gap-2.5 rounded-full py-0.5 pr-2 pl-0.5 sm:mr-2 sm:pr-3 font-semibold tracking-[-0.01em] whitespace-nowrap ${
          onLanding ? "bg-spot text-team" : ""
        }`}
      >
        {/* The mark: a team disc with a chalk play drawn on it (a run that
            curves to a dot), the same hand as the data strokes. */}
        <svg viewBox="0 0 32 32" width="30" height="30" aria-hidden="true" className="shrink-0">
          <circle cx="16" cy="16" r="16" fill="var(--color-team)" />
          <path
            d="M9 22c2.5-7 7.5-10 14-11"
            fill="none"
            stroke="white"
            strokeWidth="2.2"
            strokeLinecap="round"
            strokeDasharray="0.1 4.2"
          />
          <circle cx="23" cy="11" r="2.6" fill="white" />
        </svg>
        {/* The narrowest phones keep the mark alone; the name stays for a
            screen reader. */}
        <span className="max-[350px]:sr-only">{site.name}</span>
      </Link>
      {built.map((item) => (
        <Link
          key={item.key}
          href={item.href}
          aria-current={item.current ? "page" : undefined}
          className={`hidden rounded-full px-3 py-2 transition-colors min-[840px]:block ${
            item.current ? "bg-spot text-team" : "text-slate hover:bg-panel hover:text-ink"
          }`}
        >
          {item.label}
        </Link>
      ))}
      {options.length > 1 ? (
        <div className={docked ? "ml-auto" : "sm:ml-2"}>
          <SeasonMenu current={seasonLabel} options={options} />
        </div>
      ) : (
        <Link
          href={routes.season(team, season)}
          className={`${docked ? "ml-auto" : "sm:ml-2"} rounded-full bg-team px-4 py-2 font-semibold whitespace-nowrap text-white transition-colors hover:bg-team-deep`}
        >
          {seasonLabel}
        </Link>
      )}
      <div className="min-[840px]:hidden">
        <SectionMenu
          items={[{ key: "home", label: landing.navHome, href: routes.home(), current: onLanding }, ...built]}
        />
      </div>
    </>
  );

  if (docked) {
    return (
      <nav
        aria-label={landing.navLabel}
        className="fixed inset-x-0 top-0 z-50 border-b border-ink/[0.08] bg-white/92 px-4 text-[14px] font-medium backdrop-blur-xl backdrop-saturate-150 sm:px-8 lg:px-10"
        style={{ height: DOCKED_NAV_HEIGHT }}
      >
        <div className="mx-auto flex h-full max-w-[1360px] items-center gap-1">{contents}</div>
      </nav>
    );
  }

  return (
    <nav
      aria-label={landing.navLabel}
      className="fixed top-3 left-1/2 z-50 flex max-w-[calc(100vw-24px)] -translate-x-1/2 items-center gap-1 rounded-full bg-white/78 py-1.5 pr-1.5 pl-1.5 text-[14px] font-medium shadow-float ring-1 ring-ink/[0.07] backdrop-blur-xl backdrop-saturate-150 sm:top-5"
    >
      {contents}
    </nav>
  );
}
