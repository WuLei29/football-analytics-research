# Product

<!-- impeccable:product-schema 1 -->

## Platform

web

## Users

- **Primary: Espanyol fans** (since 29 Dec 2026, the author's mission text).
  They want to go one step further in following their team, before and after a
  match, and to draw conclusions beyond the 90 minutes and the result.
- **Secondary: football-data peers.** Club analysts, scouts, hiring managers and
  the analytics community on LinkedIn. They arrive from a shared link and judge
  in a few seconds whether the work has depth and rigour. The site must stay
  rigorous for them while it speaks to the fan.

## Product Purpose

A public, Spanish-language site, made "por un perico para todos los pericos", to
understand from data and match viewing how RCD Espanyol play, what they do well,
what they do badly and why they get their results (La Liga, 2025/26 onwards).
Success means a fan leaves understanding something they did not see in the
result, or finds it themselves in the Laboratorio, and a peer leaves convinced
the author can build the full chain. The full mission text is on `/metodologia`.

## Positioning

One step further than FBref / Sofascore-style stat pages, for one club in depth:

- **The Laboratorio, the value point.** The fan explores the data: any stretch
  of matches, two stretches compared, and the sequences. It grows over time.
- **Own models.** xG, VAEP, possession sequences and phases of play are built
  by the author from raw events, not copied from a provider.
- **Extra layers of analysis.** Detailed shot maps, reception maps, progression,
  defensive actions, pass networks, sequence traces, with every map mark linked to
  the possession chain it belongs to.
- **Authored reading.** Written interpretation of each season and match, not
  numbers alone.
- **Method shown.** Every metric is defined and traceable to how it was computed.
- **Spanish, one club deep** rather than every league shallowly.

## Operating Context

- Static Next.js site; data is exported from the local gold layer to JSON at
  build time and committed. Refreshed manually after each matchday (pipeline ->
  gold -> export -> push). No server, login or runtime API.
- Routes: landing `/`; season `/{equipo}/temporada/{season}`; match list
  `/{equipo}/partidos/{season}`; match `/{equipo}/partido/{match_id}`; squad
  `/{equipo}/plantilla/{season}`; player `/{equipo}/jugador/{season}/{player_id}`;
  the Laboratorio `/{equipo}/laboratorio` with `/equipo`, `/comparar` and
  `/secuencias` under it; `/metodologia`; `/demo` fixtures.
- Most traffic arrives from a LinkedIn link: share metadata and the first
  viewport matter.
- The author learns by reading the frontend code: components carry explanatory
  header comments and `web/README.md` walks the structure.

## Capabilities and Constraints

- Spanish only (`lang="es"`, Spanish dates). Numbers are currently formatted
  `en-GB` (decimal point) by a deliberate switch in `web/lib/format.ts`
  (`NUMBER_LOCALE`); whether to return to es-ES is open. Labels centralised in
  `web/lib/labels.ts`.
- Espanyol first; export and routes are per team so other clubs can be added.
- Data licensing (`md/WEB_PLAN.md` §6): only aggregates and visualisation-shaped
  slices are published; no per-event tables, no bulk download. Source credited
  as Opta.
- Metric definitions come from the `football-metrics` skill; chart marks and
  encodings from `espanyol-viz-design`. A redesign changes the interface, not the
  data shown.

## Brand Commitments

- Name: "El mágico en datos" (since 1 Jan 2027; before, "Espanyol Analytics"), with
  "Espanyol" in the home title and the description so that it can be found. Clearly **unofficial and independent**: not
  affiliated with RCD Espanyol or the provider.
- **The author is named**, with links (LinkedIn / GitHub) visible as the author
  of the work.
- Voice: Spanish, analytical, plain, confident; a personal analysis project.

## Evidence on Hand

- Real data: La Liga 2025/26 (380 matches) and 2026/27 in progress, from
  `web/public/data/` (exported from gold).
- Authored prose: `web/content/narratives.ts` (season and match readings).
- Design handoff (current visual authority until superseded):
  `web/design_handoff_espanyol_analytics/` (README.md, README-PLAYER.md,
  screenshots).
- No club crest, player photos, testimonials or press are on hand
  (`web/public/brand/README.md`); do not fabricate them.

## Product Principles

1. Depth is the pitch: show the extra layer a stat site does not have, then let
   the reader drill into it.
2. Every number is explainable: a definition or the path to it is one step away.
3. Interpretation over inventory: a written reading frames the charts.
4. Honest provenance: unofficial, source credited, author named.
5. Written for the fan, without diluting it for the analyst.

## Accessibility & Inclusion

No product-specific requirement established beyond WCAG 2.2 AA as the working
floor (keyboard access to the interactive maps and filters, contrast on the
warm palette).
