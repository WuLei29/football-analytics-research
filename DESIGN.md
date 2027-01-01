---
name: Espanyol Analytics
description: The coach's tactics board that RCD Espanyol's seasons are drawn on. An independent analysis built from raw Opta events.
colors:
  board: "#f4f5f2"
  panel: "#eceee9"
  panel-deep: "#e3e6e0"
  chalk: "#d3d6d0"
  slate: "#5a5f66"
  ink: "#17181c"
  white: "#ffffff"
  team: "#123e8c"
  team-deep: "#0c2d68"
  rival: "#c4372b"
  rival-ink: "#c4372b"
  sample-b: "#9c4093"
  spot: "#dfe7f4"
  spot-deep: "#cfdbef"
  spot-line: "#a3b6d8"
  spot-text: "#3f4f6e"
  good: "#17703f"
  fair: "#8a6414"
  fair-fill: "#e0b33a"
  bad: "#b3261e"
typography:
  display:
    fontFamily: "Hanken Grotesk, system-ui, sans-serif"
    fontSize: "clamp(34px, 3.9vw, 58px)"
    fontWeight: 600
    lineHeight: 1.02
    letterSpacing: "-0.035em"
  figure:
    fontFamily: "Hanken Grotesk, system-ui, sans-serif"
    fontSize: "clamp(34px, 3.6vw, 56px)"
    fontWeight: 300
    lineHeight: 0.9
    letterSpacing: "-0.04em"
    fontFeature: "\"tnum\""
  figure-medium:
    fontFamily: "Hanken Grotesk, system-ui, sans-serif"
    fontSize: "32px"
    fontWeight: 300
    lineHeight: 1
    letterSpacing: "-0.03em"
  headline:
    fontFamily: "Hanken Grotesk, system-ui, sans-serif"
    fontSize: "26px"
    fontWeight: 600
    lineHeight: 1.25
    letterSpacing: "-0.02em"
  title:
    fontFamily: "Hanken Grotesk, system-ui, sans-serif"
    fontSize: "22px"
    fontWeight: 600
    lineHeight: 1.3
    letterSpacing: "-0.02em"
  row-title:
    fontFamily: "Hanken Grotesk, system-ui, sans-serif"
    fontSize: "18px"
    fontWeight: 600
    lineHeight: 1.4
    letterSpacing: "-0.01em"
  lead:
    fontFamily: "Hanken Grotesk, system-ui, sans-serif"
    fontSize: "17px"
    fontWeight: 400
    lineHeight: 1.5
  body:
    fontFamily: "Hanken Grotesk, system-ui, sans-serif"
    fontSize: "15px"
    fontWeight: 400
    lineHeight: 1.5
    fontFeature: "\"tnum\""
  button:
    fontFamily: "Hanken Grotesk, system-ui, sans-serif"
    fontSize: "15px"
    fontWeight: 600
    lineHeight: 1.5
  label:
    fontFamily: "Hanken Grotesk, system-ui, sans-serif"
    fontSize: "14px"
    fontWeight: 400
    lineHeight: 1.45
  caption:
    fontFamily: "Hanken Grotesk, system-ui, sans-serif"
    fontSize: "12px"
    fontWeight: 400
    lineHeight: 1.25
rounded:
  row: "18px"
  panel: "22px"
  board: "28px"
  pill: "999px"
spacing:
  xs: "8px"
  sm: "12px"
  md: "16px"
  lg: "24px"
  xl: "32px"
  2xl: "40px"
  footer: "64px"
components:
  button-primary:
    backgroundColor: "{colors.team}"
    textColor: "{colors.white}"
    typography: "{typography.button}"
    rounded: "{rounded.pill}"
    padding: "14px 24px"
  button-primary-hover:
    backgroundColor: "{colors.team-deep}"
  button-tone:
    backgroundColor: "{colors.panel-deep}"
    textColor: "{colors.ink}"
    typography: "{typography.button}"
    rounded: "{rounded.pill}"
    padding: "14px 24px"
  button-tone-hover:
    backgroundColor: "{colors.chalk}"
  button-team:
    backgroundColor: "{colors.team}"
    textColor: "{colors.white}"
    typography: "{typography.button}"
    rounded: "{rounded.pill}"
    padding: "12px 20px"
  button-team-hover:
    backgroundColor: "{colors.team-deep}"
  nav-pill:
    backgroundColor: "rgb(255 255 255 / 0.78)"
    textColor: "{colors.ink}"
    rounded: "{rounded.pill}"
    padding: "6px"
  nav-link:
    textColor: "{colors.slate}"
    rounded: "{rounded.pill}"
    padding: "8px 12px"
  nav-link-hover:
    backgroundColor: "{colors.panel}"
    textColor: "{colors.ink}"
  nav-link-active:
    backgroundColor: "{colors.spot}"
    textColor: "{colors.team}"
  board:
    backgroundColor: "{colors.board}"
    rounded: "{rounded.board}"
    padding: "28px 40px 0"
  panel:
    backgroundColor: "{colors.panel}"
    textColor: "{colors.ink}"
    rounded: "{rounded.panel}"
    padding: "40px"
  panel-spot:
    backgroundColor: "{colors.spot}"
    textColor: "{colors.ink}"
    rounded: "{rounded.panel}"
    padding: "24px"
  figure-card:
    backgroundColor: "{colors.white}"
    textColor: "{colors.ink}"
    rounded: "{rounded.panel}"
    padding: "24px"
  index-row:
    backgroundColor: "{colors.panel}"
    textColor: "{colors.ink}"
    rounded: "{rounded.row}"
    padding: "16px 20px"
  index-row-hover:
    backgroundColor: "{colors.panel-deep}"
    textColor: "{colors.team}"
---

# Design System: Espanyol Analytics

## Overview

**Creative North Star: "Pizarra"**

The site is the coach's tactics board the analysis is drawn on. The ground is white enamel; flat panels are pinned on it one tone step apart; data is drawn on them in Espanyol blue for the team and marker red for the opponent, and every verdict (good, middling, bad) is green, amber or red. Surfaces have no borders. Depth comes from one surface overlapping another (the board rises over the stadium photo, a panel sits on the board) and, for exactly two things, from being raised: the frosted pill nav and the headline figure cards.

The board is calm and dense in the way a real tactics board is: large light figures, short factual lines, and strokes that look drawn by hand (round caps, round joins, straight segments). Each screen has at most one light Espanyol-blue panel, the "spot", where the page's signature interaction lives. Exits are numbered only where the order carries information (the depth ladder season, match, player, laboratorio, method).

Pizarra is the site's one world since 24 Oct 2026: built first on the landing, then screen 01, the match list, screen 02, screen 03 and `/demo`, page by page; it formally superseded the design handoff in `web/design_handoff_espanyol_analytics/` the same day. Light theme only: there is no dark mode. (Until the author's review of 24 Oct 2026 the highlight panel was a dark "night" board with lightened inks; it read as too heavy and became the light-blue spot the same day.)

**Key Characteristics:**
- White enamel board, flat tonal panels, no borders; depth by overlap, plus two raised things (nav, figure cards).
- Blue is identity (Espanyol), red the opponent's marks; green / amber / red are verdicts.
- One light-blue spot panel per screen.
- One face, Hanken Grotesk: figures at 300, text at 400 to 500, headings at 600.
- Pills for every control; generous radii for board, panel and row.
- Data drawn as round-capped marker strokes; a possession draws itself.

## Colors

A near-neutral enamel ground with a faint green-grey cast, Espanyol blue for identity, a marker red for the opponent, one light-blue highlight surface, and a traffic-light set for verdicts.

### Primary
- **Espanyol Marker Blue** (team): ink 1. The team's marks, the emphasised half of a headline, index numbers, links in the byline, the season pill, focus outlines and selection. On a light panel it is the only colour that means "us".

### Secondary
- **Marker Red** (rival): ink 2. The opponent, and negatives (4.6:1 on panel). Never decorative, never a second accent for emphasis. **On the match page (since 2 Nov 2026) `rival` is the opponent's own club colour** (see Club identity), with `rival-ink` as its text shade; everywhere else it stays marker red.

### Spot (the highlight panel)
- **Spot** (spot): the one light-blue panel per screen (1.14:1 against the board: a highlight, not a contrast jump). Also the Espanyol row band in the league table, the active nav link and the trend readout.
- **Spot Deep** (spot-deep): hover and focus step on spot.
- **Spot Line** (spot-line): pitch markings on spot.
- **Spot Text** (spot-text): secondary text on spot (6.6:1). Primary text on spot is ink; team blue reads 8.1:1 on it.
- **Team Deep** (team-deep): hover of every team-filled control (it replaced the old hover to ink).

### Verdicts
- **Good** (good): positive deltas, the levels above En la media, wins, the two labels above Media tabla (4.9:1 on spot, 6.1:1 on white).
- **Fair** (fair, fair-fill): the middle tier and draws. `fair-fill` (amber) for bars and discs, `fair` (dark amber) whenever it is text (4.6:1 on panel).
- **Bad** (bad): negative deltas, bottom tier, losses, the two labels below Media tabla (5.3:1 on spot). Distinct from `rival`, which marks the opponent.

### Neutral
- **White Enamel** (board): the page ground and the nav pill.
- **Pinned Panel** (panel): a panel on the board; index rows; the author block.
- **Deep Panel** (panel-deep): the one tone step for hover and focus, and the fill of secondary (tone) pills.
- **Chalk** (chalk): zero lines, empty tracks, pitch lines on light panels, link underlines at rest, hover of tone pills, the scrollbar thumb.
- **Slate** (slate): secondary text, captions, meta lines (5.2:1 on panel-deep).
- **Ink** (ink): primary text and the primary action pill. Shared with the legacy handoff value, and the only token the two worlds share.
- **White** (white): text on team, good and bad fills; the figure cards and the sub-cards on spot.

### Named Rules
**The Identity / Verdict Rule.** Blue means "Espanyol" and red-orange (rival) means "the opponent"; green, amber and red mean "good, middling, bad". A mark says either who or how good, never both with one colour. No other data hues; distinguish within a colour by fill, opacity, dash or size. (Revised 24 Oct 2026: the author found the verdict colours clearer than a two-ink scheme with slate in the middle.) **Exception, 2 Nov 2026 (author):** on a match page the opponent is drawn in its club colour instead of marker red. Some club colours are green (Betis, Elche, Racing, Alavés) or close to `bad`; on that page a mark's colour therefore says who, and verdicts there are only ever text figures (good / bad deltas), never marks. **Exception, 22 Dec 2026 (author):** in the lab's comparison (and its teaser on the landing, 29 Dec 2026), sample B is mauve (`sample-b`, #9c4093) and sample A team blue; B is often Espanyol too, so rival red would be wrong, and slate read as disabled. Always with its A / B label, and nowhere else on the site.

### Club identity (2 Nov 2026)
- **Crests** (`shell/Crest`): every club the site names carries its crest, contained in a square box: 20px in the league table before the name, 24px at the top of each form-strip cell, 32px beside the match-list row title, 0.8em inline before each name in the match page's h1. Decorative (`alt=""`); the name is always beside it. A club with no crest file gets a round chip in its colour with the white abbreviation. The footer's unaffiliated line says the crests belong to their clubs.
- **Colours** (`CLUB_COLOURS` in `src/export/config.py`, shipped as `color` / `opponent_color`): used only as the opponent's ink on its match page and as the chip fallback. Espanyol keeps `team`. The match page root sets `--color-rival` to the opponent's colour (every chart, the totals strokes, momentum, the maps) and `--color-rival-ink` to the same hue mixed toward ink until it reads 4.5:1 on panel (`lib/clubs.ts`; Valencia #e96c08 becomes #aa530e). Text in the opponent's colour (player-box abbreviations, the momentum name) uses `rival-ink`; marks use `rival`.
- **Known limits:** Valencia, Real Sociedad (2.7:1) and Villarreal (3.0:1) are under the 3:1 non-text floor on panel as marks; accepted by the author for recognisability. The latest-match panels (landing, match list) also take the opponent's colour (2 Nov 2026), set on the section. The form strip and the match-list xG strokes keep marker red: they show many opponents at once.

**The One Spot Rule.** At most one light-blue spot panel per screen. It is where the signature interaction lives, and its rarity is what makes it read as the place to stop.

**The Tone Step Rule.** Surfaces separate by one lightness step (board, panel, panel-deep, chalk), never by a border. Hover and focus move a surface exactly one step darker.

### Chart colour mapping

Every chart colours its marks like this (the viz components name these tokens directly since 24 Oct 2026):

- **Team marks** (shots, passes, touches, actions): team, on light panels and on spot alike.
- **Opponent marks**: rival as an outline only; a solid rival fill only for the opponent's goals. Exception, 29 Dec 2026: the rival view of a one-team chart (pass network, passing flows, xT surface) is drawn exactly like Espanyol's, with the opponent's colour in place of team.
- **Carries**: team ink, dashed. Not gold: the handoff's gold is retired (amber now means "middling").
- **Heat ramps** (touch, reception, xT surfaces): panel to team, one hue.
- **Deltas and diverging values**: good for positive / in Espanyol's favour, bad for negative.
- **Player levels**: good (Alto, Élite), fair (En la media), bad (Bajo, Muy bajo), as the clubs' zones.
- **Places in the league**: no longer coloured anywhere (1 Jan 2027). A place makes neighbours look far apart; the site uses table zones.
- **Table zones** (the lab, 30 Dec 2026, and Temporada, 1 Jan 2027; `viz/ZoneMarks`): how far a figure is from the league's mean, never a place. Nivel Champions and Nivel Europa in good, Media tabla in fair, Zona baja and Nivel descenso in bad; a style trait says "Más que la media" and its like in team; "Muy variable" in slate. Always with its bar: a 6px chalk track, half full at the mean (a 2px slate tick), full at two deviations better, filled in good / fair-fill / bad / team; empty when "Muy variable". The label is always a 12px pill, in sentences too (12% good, 16% fair-fill, 10% bad, spot, or panel-deep; spot-deep for a trait inside a spot block), beside the metric's name in a row, above it on a card. In a sentence it follows the figure and its unit, and where less is better the words say "más que la media". The 20 clubs appear only behind the block's "Ver detalle" pill: slate dots on a hairline, the sample a 12px dot in its ink with a white ring, "Media tabla" shaded spot-deep, the best end always on the right. The open detail starts with its key (the dots, the shaded zone). The scale is explained in one outlined box before each chapter's reading, open in Resumen and folded in the rest, with the credit to Marc Lamberts and the warning that it is not the table position.
- **Stretch table** (`lab/StretchTable`, 31 Dec 2026): a white card, 14px tabular rows, the Espanyol on a full-width spot pill; no verdict colours and no qualification marks. It sits left of two stacked chart cards that stretch to its height at lg; in a comparison, two tables over full-width charts. On a phone PJ and DG go; under 380px the club is its abbreviation.
- **Lab table** (`lab/StatTable`, 31 Dec 2026): the one table of the lab. A white card; from md, a 13px slate header over hairline rows; under md each row folds into its name and its figures in labelled cells, two or three across, so nothing scrolls sideways. A figure may carry its zone under it as text; one with no zone is plain, and a single note under the table says why. Blocks have no number beside the title, and no text refers to one.
- **Tipo de jugada icons** (`lab/PlayTypeIcon`, 31 Dec 2026): 20px drawings in slate, 1.75 stroke, round caps, no fill but the ball, the team attacking to the right. Always beside the name, never instead of it; hidden under 360px. In the tables and lists by tipo de jugada (1.13, 2.5 and, since 1 Jan 2027, 0.8).
- **Lab scatter** (`Scatter`, 1 Jan 2027): the means are two thin dashed slate lines at 45%, never labelled on the plot; the caption says what they are. A figure that rests on few shots prints the count beside it, in brackets.
- **Flow cursor** (lab 1.7 and 5.9): hover, tap or arrow keys light a ribbon and fade the rest; a panel readout under the chart gives counts first, then the share. The arrows move along the ribbons as one tab stop; Escape leaves.
- **Scoreline rows** (lab 5.7): per trait, a track with a dot per scoreline and a small ring for the mean club, then three cells: dot, figure, zone pill, "liga" figure. Under 270 minutes, "Pocos minutos" instead of the pill. On a phone the cells go under the track and a long label takes two lines.
- **Cost of a loss** (lab 3.5): one sentence at 17px with the figures at 600, then the main figure at 44px light and three at 26px, each with its bar. Costs are style traits (team); only danger opened is a verdict.
- **Chapter reading** (the lab): one full-width white card per chapter; the figures at 600 with their zone in brackets, then "Lo que mejor hace" and "Lo que más le cuesta" side by side under a hairline. Under `lg` each side of a row takes its own line, the bar full width under it.
- **Results**: good (win), fair-fill (draw), bad (loss).
- **xG for and against** (season page, match-list strokes, landing xG stroke): good and rival, never team blue and rival red side by side, which are the colours of Espanyol's rival (the author, 29 Dec 2026).
- **Pitch markings**: chalk on light panels, spot-line on spot.
- **Zero lines and empty tracks**: chalk.

## Typography

**Display Font:** Hanken Grotesk (with system-ui, sans-serif)
**Body Font:** Hanken Grotesk
**Label/Mono Font:** none; labels are Hanken Grotesk at 13 to 14px in slate, sentence case.

**Character:** One grotesk, used at the extremes: heavy, tightly tracked headings against very light, oversized figures. Numbers are tabular everywhere on a Pizarra page.

Loaded with `next/font/google` (variable font, self-hosted at build time) and exposed as `--font-board`; `.pizarra` sets it as the page face at 15px / 1.5.

### Hierarchy
- **Display** (600, clamp(34px, 3.9vw, 58px), 1.02, -0.035em, balanced wrap): the page's single h1. Two lines of fact (on the landing, what the site is for); the second may carry the team ink.
- **Figure** (300, clamp(34px, 3.6vw, 56px), 0.9, -0.04em): headline numbers. Units at 0.5em with normal tracking. Smaller figures follow the same light hand: score line 32px, author name clamp(28px, 3vw, 40px), index number and thumb figure 26 to 30px.
- **Headline** (600, 26px, -0.02em): the heading of the spot panel.
- **Title** (600, 22px, -0.02em): section headings on the board.
- **Row title** (600, 18px, -0.01em): index row titles; turns team blue on hover and focus.
- **Lead** (400, 17px, 1.5 to 1.55): the factual line under the h1, author body. Max 56 to 62ch.
- **Body** (400, 15px, 1.5): default text, buttons (at 600). Max 38 to 70ch depending on column.
- **Label** (400 to 500, 14px): meta, status line, captions, nav (500), figure labels (13px on phone).
- **Caption** (400, 12px): thumb captions only.

### Named Rules
**The Light Figure Rule.** Numbers that matter are large and light (300), never bold. Weight goes to the words that name them.

**The No Eyebrow Rule.** No kicker or uppercase label above a heading. Context (season, match count) goes in the line under the heading.

**The Spanish Numbers Rule.** Decimal comma and a point for thousands: `41,7`, `1.464` (`es-ES`, `NUMBER_LOCALE` in `web/lib/format.ts`). Changed from the decimal point by the author on 1 Jan 2027; do not hand-format numbers.

## Layout

- **Photo then board.** On the landing, a stadium photo runs edge to edge at clamp(220px, 36vh, 420px), with a top wash (rgb(10 20 40 / 0.38) fading to 0 by 42%). The board rises over its lower edge by 56px (phone) / 112px (lg) and is inset 12px / 24px / 40px each side, with only its top corners rounded.
- **Content width.** Inside the board, content is centred at max 1360px. Board padding 16px / 32px / 40px horizontally, 20px / 28px on top.
- **Grid.** The lead row is two columns at lg: 1.55fr and 1fr (the author's reading, depth index), gap 24px / 32px. The landing's order since 29 Dec 2026: purpose, reading and index, the Laboratorio on the spot (1fr, 1.7fr), latest match on a panel, author. Full-width panels below use 1fr and 2.2fr (heading column, content column). Everything stacks below lg.
- **Rhythm.** Panels stack 24px apart (32px at lg). Panel padding 24px / 32px / 36 to 40px. Index rows sit 8px apart. The footer starts 64px below the last panel.
- **Status corner.** The data's freshness ("Datos hasta J#") is one line locked to the top-right of the board at lg, left-aligned on a phone.
- **Breakpoints.** Tailwind defaults (640, 768, 1024px). Under 640px the latest-match pitch turns vertical (team attacking up); on a phone the nav keeps only the site name and the season pill.

## Elevation & Depth

Flat, with two raised exceptions. Depth is conveyed by one opaque surface overlapping another (photo, board, panel) and by the tone steps between surfaces. Two things are raised, because they must stand out on any ground:

- **The pill nav** (`shadow-float`: 0 1px 2px rgb(18 28 45 / 0.08), 0 14px 36px -10px rgb(18 28 45 / 0.28)), white at 78% with a strong backdrop blur and a hairline `ink/7%` ring. Over the photo, the board and the panels it always reads as a separate object. (Before 24 Oct 2026 it was an opaque board pill and vanished over the board.)
- **The headline figure cards** (`shadow-raised`: 0 1px 2px rgb(18 28 45 / 0.06), 0 8px 24px -6px rgb(18 28 45 / 0.12)), white with an `ink/6%` ring.

### Named Rules
**The Two Raised Things Rule.** Only the nav and the headline figures cast a shadow. Anything else that must read as "above" overlaps, or sits as a white card on the spot panel.

## Shapes

Large, soft rectangles and full pills. The board has 28px top corners; panels 22px; index rows 18px; every control is a full pill (999px). There are no borders on surfaces (the raised things carry a hairline ring, not a border); the only lines are data and pitch markings. Data strokes are round-capped and round-joined, drawn as straight segments between real points (no smoothing). The one arrow is a drawn 16px stroke (width 2, round caps), the same hand as the data, never a glyph.

## Components

### Buttons
Tactile pills, solid fills, colour-only hover. Nothing is filled black: the author found ink fills too heavy (24 Oct 2026).
- **Shape:** full pill (999px).
- **Primary:** team fill, white 15px/600 text, 14px by 24px padding; hover to team-deep. The main action ("Ver la temporada", "Ver el partido completo", "Ver los N partidos"), with a trailing arrow.
- **Tone (secondary):** panel-deep fill, ink text, same size; hover to chalk. Second actions and outbound links.
- **Team:** team fill, white text, 12px by 20px; hover to team-deep. The season pill in the nav, LinkedIn in the author block.
- **Switch:** two pills in a spot track; the pressed one team-filled (`aria-pressed`), the other team text, hover spot-deep. The lab's and the maps' switches.
- **Focus:** a 2px team outline, offset 3px.
- **Motion:** colour transition only (Tailwind default 150ms).

### Navigation
- **Pill nav:** one frosted, raised pill (see Elevation) fixed 12px (20px from sm) from the top, centred, max width viewport minus 24px. On the left the mark (a 30px team disc with a dotted chalk run ending in a dot) and the site name at 600; built sections as 14px/500 slate links (8px by 12px, hover panel with ink text), shown from 840px (five sections need 775px since Laboratorio joined, 29 Dec 2026); below that, a 40px round menu button at the right end (panel-deep, three ink strokes, `SectionMenu`) opens them and Inicio as 16px rows in a `Dropdown`, the current one on spot in team; under 350px the site name gives way to the mark; the season as a team pill on the right. Unbuilt sections are omitted, not shown inert. The current section (`active`) is marked `aria-current` and sits on spot in team ink; on the landing that is the site name.
- **Blackboard** (`sequence-lab/Blackboard`, 24 Dec 2026): a white pitch cut into 3, 9 or 30 zones. A chosen zone takes a `team` tint; each step is a numbered `team` disc at the centre of its zones, joined by a `team` arrow, solid when the steps are consecutive and dashed when they are not. Zones are buttons with one roving tab stop. The step list sits beside it, below it on a phone.
- **Docked nav** (`PillNav docked`, 13 Nov 2026, the Laboratorio's work pages): the same contents as a full-width bar fixed to the top edge, 56px tall (`DOCKED_NAV_HEIGHT` in `lib/routes.ts`), white at 92% with the backdrop blur and an `ink/8%` hairline underneath instead of the float shadow; contents in the 1360px column, the season pill pushed right. For pages with long controls and menus, where a floating pill sits over what they open. Anything sticky beneath it offsets by `DOCKED_NAV_HEIGHT` (the lab's sample-and-chapters strip: board at 95% with blur, chalk hairline under).
- **Season menu (`SeasonMenu`, 3 Nov 2026, replacing the season pills under the h1):** the nav's season pill gains a white chevron and opens a `Dropdown` panel, on every page and on phones; the current season on spot in team, the others step to panel on hover. It keeps the section: the landing goes to that season's landing (`/` for the home season, `/{team}/inicio/{season}` otherwise, and only seasons with a match played), Temporada and Partidos to themselves, a match to Partidos, a player to Plantilla. With one season to offer it stays a plain link.

### Cards / Containers
- **Board:** the page sheet; board colour, 28px top radius.
- **Panel:** panel colour, 22px radius, 24 / 32 / 40px padding, no border, no shadow.
- **Spot panel:** spot colour, 22px radius, ink and spot-text type. One per screen. On the season page it holds white sub-cards (18px radius) to separate its parts.
- **Figure card:** white, 22px radius, raised (see Elevation). Only for headline figures.

### Season figures (landing, `SeasonFigures`)
Beside the h1, in the narrow column of the lead grid: one raised white card with the season's name (row title), position, points and xG difference as light figures, the `wide` xG stroke (420 by 96, stroke 2.5, dot 5) across the card, its caption, and the record in one 14px line. Between sm and lg the stroke sits beside the figures.

### Season reading (landing, `SeasonReading`)
Moved from the season page on 29 Dec 2026 (the author). A panel: the drawn team-blue quotation mark and the heading; the paragraphs at 17px (text alone: the numbers are the figures card's), with checked figures as team/600 underlined links to the page or lab comparison that shows them; "Escrita después de la jornada N" in slate; two pills. Figures inside the prose are links, never coloured verdicts.

### Lab teaser (signature, landing spot, `LabTeaser`)
Left, heading, lead and three white rows (the lab's tools). Right, a white card: preset pills (`aria-pressed`), the samples A (team) and B (`sample-b`) with their match counts, six rows, each with A's value, a chalk band from La Liga's lowest club to its highest with a tick at the mean and one disc per sample, B's value, and the difference (good / bad, slate for a style trait). A value outside the band sits on a hairline beyond it. The pill opens the same comparison in the lab (`?comparar=`). No league places until the ranking reference is chosen by the user.

### Depth index (signature)
A numbered list of whole-row links, 01 to 05. Each row: a light 26px team-ink number, an 18px/600 title with a one-line slate dek, and a small real thumbnail on the right (76px, 112px from sm). Panel fill, 18px radius, 16px by 20px padding. The rows share the height of the reading beside them, so both columns end level. Hover and keyboard focus step the row to panel-deep, turn the title team blue and slide in the arrow (200ms opacity and translate). An unbuilt row renders inert with "Pronto" in place of the thumbnail.

### Numbered exits
The foot of every page but the landing (`components/shell/Exits`): the depth index's five levels as tiles, stacked on a phone and five across at lg, without thumbnails (they would repeat the page's own charts). Same number, title, dek, hover and focus as the depth index. The current level sits on panel-deep with "Estás aquí" and `aria-current`; an unbuilt one is inert with "Pronto".

### Season page blocks (screen 01, 24 Oct 2026)
- **Figures:** five raised figure cards (2 / 3 / 5 across; the fifth spans both columns on a phone). Each: the zone label (pill), the name (500, ink), the light figure, the zone bar, the secondary value (slate). Under 5 chosen matches, no label and no bar. Under the cards, the folded "Cómo leer las etiquetas" box. Only "%" is printed as a unit.
- **League table:** no rules; 14px rows, tabular. A 3px zone bar is good (1 to 4), good at 45% (5), bad (relegation). Signed differences good / bad, also on the club's own band (spot, full pill radius). GF and GC sit after P (29 Dec 2026). Phones drop the PJ G E P GF GC columns. The table of a stretch has no zone bars: its places qualify nobody.
- **Form strip (white card on spot):** one link per match: opponent and venue (12px slate), a 28px result disc with the table's letter (G good, E fair-fill with ink letter, P bad), the score (16px), the xG difference (18px/600, good or bad: the figure the cell is read for), then a pair of 4px round-capped bars (xG for in good, against in rival, one scale for the strip, never under 2.0). A chalk hairline between matches, none at the start of a row. Five to a row on a phone. Hover and focus: spot.
- **Trend chart (`SeasonTrend`, white card on spot):** one plot, one axis, one slate zero line (1 Jan 2027). One bar per match, its xG difference, good above zero and rival below at 32% opacity (75% when selected); over the bars xG for (good, solid) and xG against (rival, dashed) as 2.5px lines, each the mean of the last 5 matches. No area between the lines: the bars say it and both together hid the lines. Under 10 matches the lines join the matches themselves and the key says so. The plot takes the height that is left, never under 220px, so the card ends level with the league table (whose rows share any height the other way round); strokes do not scale. Chalk ticks, HTML labels at 12px. The selected match is a spot column with a 9px dot on each line; a spot readout card names it (matchday, result, opponent, venue, score, its xG pair, the mean) and never changes height. Hover or tap a column, or Tab to the chart and use the arrow keys; the latest match is selected by default; the readout is `aria-live`.
- **Match filter (`SeasonFilter`):** one full pill per coach or half, name in 14px/600 and its matchdays in 13px, pressed team-filled, the others panel-deep; after them the matchday menu (a dropdown: two selects for a run, a checklist for any group), team-filled when it holds the choice; then a home / away switch that combines with either. One slate line under it says what is compared with what. Blocks far from it repeat the stretch in team ink beside their heading.
- **Defined term (`viz/DefinedTerm`):** a metric's name, or a match-page block's heading, with a dotted chalk underline; its definition opens under it on hover, tap or focus as a white floating card, and Escape closes it.
- **Level of a player's figure** (1 Jan 2027, in place of the percentile and its track; `lib/player/level.ts`): the clubs' `ZonePill` and `ZoneBar` with Élite, Alto, En la media, Bajo, Muy bajo, by distance to the mean of the position. The mark on the bar is the mean. "Muy variable", a metric not ranked or a player under the minutes gate: the figure over an empty track. The percentile is only in the name's definition.
- **Team profile (`TeamProfile`):** the 24 metrics in four panels (one column, two at sm, four at xl), always open, before the best and worst. Each row: the defined term (14px slate), the figure (17px/500) with its zone pill at the right, the zone bar.
- **Best and worst (`season/SeasonStandouts`, 1 Jan 2027):** two panels side by side at lg, "Lo que mejor hace" and "Lo que más le cuesta". Each opens with a slate line that says how many really stand out, then up to six metrics in two columns of three (one on a phone): defined term, 28px light figure with its zone pill, zone bar. Never a metric from the other side of the mean: a free cell says in words that there are no more. Under 5 matches one line on a panel replaces both cards.
- **Leader rows:** row radius, 15px; the leader is a team row in white (hover team-deep), the rest step to panel-deep.

### Match list blocks (24 Oct 2026)
- **Latest match (spot panel):** heading, meta line (matchday, date, venue), a 32px result disc with the scoreline at figure-medium (home–away order), the xG for–against at 32px light (for in team, against in rival) with the net in good / bad, the primary pill. The shot legend sits under the pitch (`ShotLegend`). Beside it `MatchShots`: every shot of the match on a spot-line pitch, `ChainPitch`'s encoding, static (one labelled image; nothing to focus).
- **Match rows (`MatchIndex`):** whole-row links on panel, 18px radius, 8px apart, newest first. Matchday · date · venue in 14px slate over the opponent as the 18px/600 row title; a 28px result disc and the score at 22px light; a flat pair of 4px round-capped xG strokes (for in good over against in rival, 120px, one scale for the list, floor 2.0) with the values in slate and the net in good / bad; a 112px Espanyol shot thumb (lg only). Hover and focus as the depth index (panel-deep, title team, arrow slides in). On a phone the xG line drops under the title.

### Match page blocks (screen 02, 24 Oct 2026)
- **Layout:** the handoff's block order, at the author's request: momentum; totals beside the pass network; shot map beside the xT surface (2.1 : 1); progression beside defensive actions; the sequence block on the spot; player boxes; the reading last. Each block is a panel; no figure cards (one match has no rank to chip).
- **Header:** h1 = scoreline home first, each name after its crest (0.8em, Club identity), then the result read against the xG in team blue; one slate line (competition, matchday, venue, date, half time, xG); the match picker (a tone pill around a native select) and "Todos los partidos" top-right.
- **Maps (`MatchMap`):** on chalk pitches in their panels; a white readout card under each (`aria-live`), and since 1 Nov 2026 a white hover card on the mark too (the handoff's black ones stay retired); the key in slate under it; the defence map's type filter as pills (pressed = team). Marks: one tab stop per map, arrows walk them in match order, Enter opens the chain in the sequence block; keyboard focus is a solid ink ring, the mark whose chain is open a dotted ink ring.
- **Hover card (`viz/HoverCard`, 1 Nov 2026):** beside the mark under the pointer on every interactive chart (the three maps, momentum, pass network, the player's event map, and since 2 Nov 2026 the sequence pitch): white, 12px radius, float shadow and hairline ring, a 14px/600 title with a dot in the mark's ink, 13px slate lines; above the mark, below near the top edge, anchored left / right near the sides. Added beside the readouts, not instead of them; pointer only on the maps (the keyboard reads the readout).
- **Legend as filter (`MatchMap`, 1 Nov 2026):** each key entry is a quiet button, no pill or fill; hover or focus underlines it and shows "Clic para filtrar" in 12px slate at the end of the key; a click keeps only that kind (pressed: team text at 600, the rest at 45%); a second click clears it. Shots: side, goal, on target (goals included, as in the totals), off target or blocked; progression: chipped pass, other passes, carry, failed (only when one is drawn); defence: won, lost. Both action maps add "Acaba en tiro" and "Acaba en gol", with their counts, when the match has any.
- **How the play ended (`MatchMap`, 1 Jan 2027):** on the progression and defence maps the fill says it, as on the shot map. A play that ends in a shot: a 2 m ring round the diamond, or a thicker arrow whose head is a hollow circle. In a goal: a solid disc with the diamond in white, or a solid circle at the tip. The other actions drop to 38% when any is marked. Team ink only; no green, which on this page can be a club's colour.
- **Level panels (1 Jan 2027):** panels side by side end level with no grey left over. A block's caption opens from its heading (`DefinedTerm`) instead of sitting under it, the totals' rows share out the height, the maps' readouts grow, and the column ratios (1.93 : 1, 1.2 : 1) make the pitches come out even.
- **Momentum and network interaction (1 Nov 2026):** each goal and substitution group on the momentum chart, and each pair and player on the pass network, is a button with a hover card (scorer, score, shot xG; who came on and off; passes between a pair, each direction, key passes and assists; a player's touches). The active momentum marker gets a ring in its side's ink; the network dims everything not involved to 0.08 (pairs) and 0.3 (players).
- **Sequence pitch interaction (2 Nov 2026):** every action of the open chain (`SequenceDetail`, match and player pages) is a button in chain order, one tab stop, arrows walk it; hover or focus shows the hover card (action and clock; player and shirt number; completed or failed, metres forward or back, shot xG; how the chain began on the first action and how it ended on the last; "Acción n de N") at a line's midpoint or a point event's spot, fades the other actions to 0.3 and lays a faint team halo along the active one. The old dark team-deep tooltip, unused since the Pizarra move, is gone. Since 28 Dec 2026 the card also words what is not drawn (the opponent's missed tackle or deflection), a jump of 3 m or more between two actions is a sparse row of slate dots without an arrowhead (loose ball, or a move Opta did not log), and an offside pass ends in a small team flag. The key lists these two only on a chain that has them.
- **Passing flows (`PassFlows`, 12 Nov 2026):** a "Red de pases / Flujos" pill switch (MatchMap's type pills) above the network pitch swaps the network for zone-to-zone flows. Kept deliberately quiet, at the author's request: curved team arrows only, width and opacity by count, a fixed small head, the 30-zone grid as a plain chalk hairline, markings in slate at 55%, the start-zone fill at most 8%; nothing written on the pitch, the counts in the heading's definition. Hover dims the rest to 0.1.
- **Mark encodings:** shots as the chain pitch; an own goal a white disc with a ring and a dot, one size (`OwnGoalMark`, 28 Dec 2026), at the end of the team that benefits and in the colour of the scorer's team, on every shot map but the player's; progressive pass a solid team arrow (curved when Opta marks it as chipped, straight otherwise; since 29 Dec 2026, with a slate line under the key saying that straight is not "along the ground"), carry a dotted team arrow, failed at 0.32 opacity; defensive actions team diamonds, filled when won, outline when lost; the average line dashed slate.
- **Sequence block (the spot, `MatchSequences`, halves shared with screen 03 in `components/sequences/SequenceParts`):** heading and xT / VAEP switch (pressed pill team-filled in a spot-deep track); left, a white card with the chain large (name, meta line, `SequenceDetail`, the marks key, five light numbers, "Acción por acción" as a disclosure); right, a white card with the scrolling list, rows step to panel on hover, the selected one on spot in team.
- **Espanyol / rival switch (`SideSwitch`, 29 Dec 2026):** the type pills, over the pass network and flows (a second row, holding for both) and the xT surface. The team shown attacks up; the pressed pill stays team-filled, the chart takes the opponent's colour. One scale for both sides, so a shade, a width or a circle means the same on each.
- **Totals:** 20px light values either side of a 14px slate label, over a 6px chalk track holding two round strokes (team / rival) that meet at the split; one or two columns; which side is which said by the two names with a dot in their ink, beside the heading. Percentages carry their "%"; the crosses read "3/7", the attempts at 14px slate and the bar split by the completed; the four rows with a definition of their own are defined terms (`DefinedTerm centred`).
- **Player boxes:** panels of six rows; abbreviation in team or rival-ink, name 15px/500, light figure; the leader row white.
- **Chart ground `--viz-ground`:** the colour the charts draw halos, casings and node fills in. The panel classes set it (`bg-panel`, `bg-spot`, `bg-white` in globals.css), so a chart reads right on whatever surface holds it; default white. (Until 24 Oct 2026 a transitional `.pizarra-viz` adapter remapped the handoff tokens instead.)

### Player page blocks (screen 03, 24 Oct 2026)
- **Layout:** the handoff's order: header; toolbar (player picker left, match filter right); the profile card (360px) beside the event map; the comparison cards; the sequence block on the spot.
- **Header:** two-line h1 (name; position and shirt number in team), the age and minutes line, the status corner.
- **Dropdowns (`shell/Dropdown`):** a tone pill trigger with a chevron; a white panel, row radius, hairline `ink/12%` ring, no shadow; rows step to panel on hover, the current one on spot; presets as pills (pressed team); checkboxes in team. The match filter has "Desmarcar todos" (team text link) beside "O elige partidos": it clears every box as a draft (presets unpressed, a spot line says the page changes with the first tick), since an empty selection cannot be drawn.
- **Profile card:** a panel holding the photo block (a photo on white, cropped from the top so a head is never cut; without a photo, panel-deep with a light chalk numeral), a white name plate and a team shirt chip over it, the bio grid (13px slate labels, 14px/500 values), and the four KPIs as white cards. **Since 30 Dec 2026** a KPI is a per-90 or a rate in ink, its total under it in 13px slate, and the pill above the figure is the level its own card prints (a percentile until 1 Jan 2027). Under the match filter the pill goes and the line under the figure names the season's figure and level. No squad ranks.
- **Event map (`player/EventMap`):** mode pills, a "Ver" heat / events switch, defence type pills; one SVG; the readout card and keyboard model of the match maps (marks and heat zones are buttons). Rest of passes slate and headless, progressive passes solid team, carries dotted team, assists thicker team, starting at a boot in a white badge (an end dot until 1 Jan 2027), failed faint; heat panel to team with cased ink markings. Since 2 Nov 2026 the key is a filter, as on the match maps: each entry naming a kind of mark is a quiet button (hover underline, "Clic para filtrar"), pressed team at 600, the rest at 45%; heat zones are never filtered; a mode or display switch clears it. Since 30 Dec 2026 an arrowhead here is a drawn triangle and the shaft ends at its base (`lib/viz/arrows.ts:arrowHead`), never an SVG marker on a round-capped line, whose cap pokes out of the tip. Carries: every one from 5 m, "Longitud" pills 5 / 10 / 20 m, progressive dotted team, the rest dotted slate. Since 1 Jan 2027 the pills go in the order of play (defensive, touches, receptions, passes, progressive, carries, key passes, shots) and the map still opens on the passes, a goalkeeper's on the goal; the shots fill the panel with the attacking half, attacking up, and a shot from further back stretches it; a group shows its % from five passes.
- **Goal view (`player/GoalView`, 30 Dec 2026):** the goal at its real proportions, seen from the pitch: slate frame at 55%, white mouth, chalk net, two dashed slate lines for the thirds. One size of mark: goal solid, save 0.4, off target hollow, woodwork dashed; for a goalkeeper a save solid, a goal conceded hollow. Shots off target keep their order outside the frame at a shortened distance. Under each third the count ("3 de 8", 22px light), the % at 15px only from five shots, "LaLiga 39 %" in slate. No verdict colour: with this few shots a green would be luck. The white card below holds the whole goal's line and becomes the readout. Since 1 Jan 2027 the marks are 0.09 m, and that line gives the % over or under La Liga's mean, only from 30 shots on target.
- **Pass groups (12 Nov 2026):** Pases and Progresivos open on a "Ver: Grupos / Todos" switch (the heat / events pills). Grupos: five bent team arrows, width and opacity by count, a small fixed head, and since 30 Dec 2026 its completion % as a 12px/600 white pill on the arrow (beside it when the arrow is short), nothing else on the pitch; the caption says how much of the season they cover. A click shows that type's passes with the type arrow at 40% on top; "← Todos los tipos" (a quiet team text button) or Escape goes back.
- **Comparison with La Liga (`player/PlayerPercentiles`):** four `PercentileCard` panels; each row, as the team profile's, is the name, the figure at 17px/500 with its level pill at the right, and the bar. The caption runs the full width and the five pills follow it, from worst to best. Every name is a defined term (`player/MetricName`): what it counts, "Menos es mejor." when it is, the mean of the position and the percentile, and how far to trust it. "Muy variable" since 31 Dec 2026, with a panel under the cards that explains it; the utility note is a pill.
- **Second position (`player/SecondPosition`, 31 Dec 2026):** a panel under the percentile cards with six light 28px figures, a slate label above and La Liga's average below, 2 / 6 across. No bar and no verdict colour: a handful of matches. The header's second slate line (15px) gives the split of minutes.
- **Sequences:** the spot panel: heading and switch, a white strip of four aggregate figures (since 30 Dec 2026 the shares of very dangerous plays and of plays ending in a shot, La Liga's under each, and a note), each play's "Más peligro que el 99 % de las jugadas de LaLiga" in slate, `ChainCard` (his nodes in `--viz-focus`, spot-line) beside `SequenceList`; a chain opened from the map carries a spot bar with the way back.

### Marker strokes and thumbnails
- **xG stroke:** a chalk zero line (1) and one stroke through each match's value, round caps, ending in a dot on the latest match: good above zero, rival below, changing on the line itself; the area to zero in the same colours (0.28 above, 0.22 below, crossings interpolated). Team blue over rival red until 29 Dec 2026. Lead size 220 by 64 (stroke 2, dot 4); thumb 112 by 32 (1.5, 2.75). Symmetric around zero, never flatter than plus or minus 1. The landing's wide one has a cursor since 1 Jan 2027 (`XgStrokeReader`): a slate hairline and a dot on the match, named in one line under the drawing (matchday, opponent, venue, score, xG, difference); hover, tap or arrow keys, resting on the latest match.
- **Shot legend (`ShotLegend`, landing and match list):** real marks, not sentences, in a right-aligned row right under the pitch, 13px spot-text: goal, on target, off target or blocked (team), the rival's abbreviation (rival outline), three growing circles for size = xG, and on the landing the dimmed "sin posesión dibujable" mark.
- **Pitch thumbs:** chalk markings; shots as team circles (filled for goals).
- **Comparison thumb:** four chalk tracks with a team and a `sample-b` disc, real positions.

### Chain pitch
On a panel since 29 Dec 2026 (the spot is the lab's): every shot of the latest match on a chalk pitch, sized by xG (area proportional), solid for goals, half fill (0.45) on target, hollow off target. Team shots in team are focusable buttons; rival shots in rival are outline-only context (solid only for goals). Hover, focus or tap on a team shot draws its possession as one team marker stroke that draws itself (stroke-dashoffset 1 to 0, 0.9s, cubic-bezier(0.16, 1, 0.3, 1); no animation under reduced motion). The highest-xG chain is drawn by default. The selected shot gets an ink outline; keyboard focus an ink ring drawn inside the figure. Shots with no drawable chain are dimmed to 0.4 and are not controls.

### Footer
Provenance at 14px slate in two columns (1.55fr, 1fr): source, metrics note, unaffiliated line (which since 2 Nov 2026 also says the crests belong to their clubs), the CC BY photo credit (only on a page that shows the photo: `photoCredit`); the author with links and the build stamp on the right. Links are ink with a chalk underline that turns team on hover.

## Do's and Don'ts

### Do:
- **Do** put `.pizarra` on the root element of every page that moves into this world; it sets the face, size, tabular numbers, selection and focus.
- **Do** use only the Pizarra tokens (board, panel, panel-deep, chalk, slate, ink, team, team-deep, rival, rival-ink, spot, spot-deep, spot-line, spot-text, good, fair, fair-fill, bad) and the board / panel / row / pill radii.
- **Do** separate surfaces by one tone step and show hover and focus as one step darker.
- **Do** draw data as round-capped strokes, blue / red for who and green / amber / red for how good, and remap legacy charts with the chart colour mapping above.
- **Do** name the author on every Pizarra page and credit the stadium photo (Elemaki, CC BY 3.0) wherever it appears.
- **Do** keep numbers formatted through `web/lib/format.ts` (es-ES).
- **Do** respect `prefers-reduced-motion`: drawn strokes appear without animating.

### Don't:
- **Don't** use borders on surfaces, or shadows on anything but the nav and the figure cards.
- **Don't** use a black (ink) fill for a control or a highlight; use team.
- **Don't** add data hues beyond identity and verdicts; carries are dashed team ink, not gold.
- **Don't** use more than one spot panel on a screen, or add a dark mode.
- **Don't** put kickers or uppercase eyebrows above headings, or decorative section numbers; numbers are allowed only where order carries meaning.
- **Don't** use Unicode glyphs as icons; use the drawn arrow.
- **Don't** reintroduce the design handoff's tokens, faces or classes (paper, card, blue, gold; Outfit / Figtree / DM Mono; `.card`, `.eyebrow`, `.label`, `.dek`). They were deleted on 24 Oct 2026; the tag `pre-redesign-2026-10-23` has them.
