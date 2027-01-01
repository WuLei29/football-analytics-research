# Changelog — project state history

Moved out of `CLAUDE.md` on 10 Oct 2026 so that file stays a set of rules and
pointers rather than a diary. Newest first. Everything below is the verbatim
"Current State" section of `CLAUDE.md` as it stood on 29 Sep 2026; add new
entries above it, dated, with measured before/after numbers.

The evergreen traps from these entries were also copied into `CLAUDE.md`
("Traps") and the path-scoped `.claude/rules/*.md`.

---

## 1 Jan 2027 — Second review, stage 5: Discurso

`WEB_REVIEW_VF.md` §5 (V1, V4, V5, V7, D1). Texts only: no export, metric or data change. V6 (the method, with a real case) is left for an article.

- **The name** (V1): "Espanyol Analytics" is now "El mágico en datos" (`site.name`). The home tab and the link preview say
  "El mágico en datos · Cómo juega el Espanyol" (`site.title`).
- **Mission** (V4): on the landing and `/metodologia`, what is under the site: the database, the author's models, the metrics.
- **Football and data engineering** (V5): one sentence in the mission. No SkillCorner figures, by the author's decision.
- **Why labels** (V7), in "Cómo se compara": places against distances, with the points of 2025/26 (10th to 18th, 4; 1st to
  3rd, 22) read from `model/vaep.json`, and the two scales. Credit to Marc Lamberts for the scales and to Gradient Sports for
  telling luck from skill; the names, the cuts, the two-halves test and the pull to the mean as calculated here are ours.

## 1 Jan 2027 — Second review, stage 4: Laboratorio

`WEB_REVIEW_VF.md` §5 (V27, V32 to V44, V46, V47). Gold and silver untouched; one export, `--only lab,vaep`, and nothing in
the files changed but the new fields and the value map without the goalkeeper. Definitions and scores: `DATA_LAB.md` §9.10.

- **Value by tipo de jugada only** (V32): VAEP **per match** of each type, with its icon, plays per match and the gain per 100
  plays as detail. Steadier than the old per-100 figure: positional 0.62 -> 0.89, set pieces 0.17 -> 0.59. The block by kind
  of action is gone (the author), and with it the rivals' VAEP (`a`, `an`) from the files.
- **Value of defending per 100 actions** (V41), no longer per match: interceptions 0.68 -> 0.56 from 2025/26 to 2026/27. Tackles: no zone (0.20).
- **Value map without the goalkeeper** (V33): centre of the own box 0.75 -> 0.11 and 0.97 -> 0.11 per 10 matches.
- **New metrics**: touches in the rival's box (V38, 0.89), own errors that end in a shot or goal (V44, 0.24: a count, no zone),
  six traits by scoreline (V47): a zone in 15 of 18, from 270 minutes; xGD only when drawing. Their league mark is now the
  mean club, not the league added up (2026/27, xGD ahead: +0.52 -> +0.14).
- **Style map** (V39): passes per possession against seconds from winning the ball to the shot, with the shots behind each
  point. Passes and direct speed said the same (correlation -0.93).
- **Phases** (V34 to V36): the flow's readout gives the count ("De esas 21: 8"); what follows each phase opens on % to a shot, xG behind a button.
- **Best and worst in every chapter but Marcador** (V40); high regains in a sentence, the repeated map out of Transición
  (V42); losses in one sentence (V43); first goal with the flow's cursor and keyboard (V46); both halves of 2025/26 always
  in the match menu (V27); no "media X" on the scatters (V37).
- **Temporada**, through the lab's metrics: in 2026/27's six worst, box touches replace aerial duels; 2025/26 the same.

## 1 Jan 2027 — Second review, stage 3, second half: Jugadores

`WEB_REVIEW_VF.md` §5 (V16 to V25, D3). Gold and silver untouched; the 51 player files re-exported. Nothing in them
changed but `versus`, the pass rows' VAEP and restart flag, and six pass groups that went.

- **Levels instead of percentiles** (V22, `lib/player/level.ts`): Élite, Alto, En la media, Bajo, Muy bajo, by distance to
  the mean of the position, pulled to the mean by few minutes and by metrics that swing by chance. All of La Liga, 2025/26
  and 2026/27: 7 and 5% Élite, 17 and 16% Alto, 48 and 56% En la media, 25 and 21% Bajo, 3 and 2% Muy bajo. On the cards and the
  four KPIs; the percentile is in each name's definition. "Muy variable" and the minutes gate stay.
- **A definition on every metric** (V25): 73, in `spineMetricDefs`.
- **Pass groups of 10 or more** (V18): Roberto Fernández lost a "type" of one pass; also Bauzà (3), Hinojo (4), Zaragoza (5), Santiago (6) and
  Dolan (8). Under a match filter a group shows its % from five passes.
- **Progresivos** (V20): the best 60 by VAEP, no longer xT, and without corners and other restarts, as on the match page.
- **Maps**: shots on the attacking half at the width of the panel (V19); a boot where an assist starts (V21); pills in the order of
  play, still opening on the passes (V23).
- **Goal view**: smaller marks (V16), and the % over or under La Liga's mean from 30 shots on target (V17).

## 1 Jan 2027 — Second review, stage 3, first half: Partidos

`WEB_REVIEW_VF.md` §5 (V12, V14, V15, V26). Gold and silver untouched; the 55 match files re-exported, and nothing
in them changed but the xG split and the new fields. Player files identical.

- **How the play ended** (V14, WEB_DATA §7.1): on the progression and defence maps, a ring for a play that ends in a
  shot, a solid disc for a goal, the rest faded; both are legend filters. Counted over the whole play, so rebounds count
  ("en la segunda jugada"): 920 marks against 786 by chain alone; in a goal, 116 against 86.
- **Panels end level** (V12): the captions open from the headings (`DefinedTerm`), the definitions are shorter, and the
  rows and readouts share out the spare height. Before, 133 px of grey under the totals and 64 px under the xT surface.
- **Danger explained** (V15, V26): "Más peligro que el 94 % de las jugadas de La Liga" on every play of the match page, as
  on the player page, and how to read the % in the block's intro. "Muy peligrosas" is now "Entre las de más peligro".
- **Set-piece and open-play xG by tipo de jugada**, as Temporada and the lab. Open play / set piece, 2025/26:
  Espanyol 24.22 -> 29.15 / 11.47 -> 14.44, rivals 31.54 -> 38.54 / 12.00 -> 13.37; 2026/27: 12.52 -> 15.65 /
  4.17 -> 4.26 and 12.75 -> 14.47 / 6.62 -> 6.97. Total xG is the same.

## 1 Jan 2027 — Second review, stage 2: Inicio and Temporada

`WEB_REVIEW_VF.md` §5 (V3, V8 to V11, D2). Gold and silver untouched; table, overview, filter and lab files re-exported.

- **Two cards** (`season/SeasonStandouts`): the six best and six worst of the lab's 33 metrics, over the chosen
  matches, with a line that says how many really stand out. 2026/27: none of the best six, all of the worst six;
  2025/26 has only five above the mean. They sit under the four profile cards, which stay open (the author, after seeing
  the 24 metrics folded).
- **Labels instead of places** on the KPIs and the 24 metrics, the same as the lab's (`lib/season/readings.ts`);
  `lib/rank.ts` is gone. Goals: r 0.81. "Muy variable": set-piece goals (0.19), tackle success (-0.02), take-on success (0.12
  without Barcelona and Real Madrid). Possession, crosses and attempted progressive passes are traits of style here too.
- **Progressive passes without the goalkeeper's**, in Temporada and the lab (WEB_DATA §5.2): a match, 2025/26 98.5 -> 80.8
  (3rd in both), 2026/27 96.0 -> 79.5 (3rd -> 5th); completed 41.0 -> 35.2 and 40.8 -> 34.5. The player box: Edu Expósito, not the
  two goalkeepers.
- **Set-piece and open-play xG** by tipo de jugada in Temporada, as the lab had it: set-piece goals 10 -> 12 and 3 -> 2.
- **Trend**: bars and lines in one chart, level with the league table.
- **Landing**: a cursor on the xG stroke names each match (`landing/XgStrokeReader`).

## 1 Jan 2027 — Second review, stage 1: one language for the labels

`WEB_REVIEW_VF.md` §5 (V2, V28 to V31, V45). Site only: no export, metric or data change.

- **Numbers in Spanish**: `41,7` and `1.464` everywhere (`lib/format.ts`, grouping forced because
  `es-ES` leaves four digits without it), and the six typed by hand in the texts.
- **Zone labels are always a pill**, in the readings and tables too; in a row, beside the metric's name.
- **"Cómo leer las etiquetas"**: a box before each chapter's reading, open in Resumen, with the
  credit to Marc Lamberts (also in the sources of `/metodologia`).
- **"Ver detalle"** opens with its key: club, Espanyol, zone of media tabla.
- Where less is better, the reading says "más que la media" beside the label.

## 31 Dec 2026 — The second position on the player page

`positions` added to `players/{id}.json` (WEB_DATA §9.z); the 51 files are otherwise unchanged.

- **Header**: "Minutos por posición: central 54 %, lateral izquierdo 31 %", from 20% of his minutes
  (17 player pages over the two seasons). It replaces the "Polivalente" pill where both would show.
- **"Cuando juega de lateral izquierdo"** (`player/SecondPosition`): six steady figures per 90 from
  those minutes alone, beside La Liga's average there; no percentile or colour. From 15% of the club's
  minutes: Hartman, Javi Hernández and El Hilali in 2026/27, nobody in 2025/26.
- **Percentile caption**: "Sus cifras incluyen 394 minutos en otras posiciones", from 20%.

## 31 Dec 2026 — Player percentiles: which ones can be trusted

Idea from Gradient Sports ("Luck, Team or Player?"); test, scores and rule are ours
(`ANALYTICS_REVIEW_2026.md` §2). No export or gold change: the site decides it.

- **The scores**: `python -m src.export.player_reliability --write` (35 s) splits every player's
  2025/26 matches into two random halves, 1,000 times, and writes `web/lib/player/reliability.ts`.
  It first checks each formula against gold's season value. Run it again at the end of 2026/27.
- **The rule** (`web/lib/player/trust.ts`): of the 162 ranked bars, 15 print "Muy variable" with no
  bar (under 0.3; save %, goals prevented, take-ons %, crosses %...), 24 keep a bar with no colour
  (0.3 to 0.5) and 123 stay as they were. The headline KPIs follow the same rule.
- **Texts**: a definition on each of those metrics, a box under the cards, "los percentiles aún son
  provisionales" until matchday 38, and "Cuándo fiarse de una cifra" on `/metodologia`.
- `DefinedTerm` gains `end`: a definition in the right-hand KPI ran off a phone.

## 31 Dec 2026 — Laboratorio, stage 3: Transición and Balón parado

The author's review (WEB_REVIEW_VF TR1, B1, B2; DATA_LAB §9.9). Export of `lab`: one field added
(`t.corners`), none changed. It closes the Laboratorio's `equipo` and `comparar`.

- **3.5**: opens with a sentence with the sample's figures; the cost of every 100 losses is the main
  one. Costs carry a style label in blue, only "Peligro abierto" a verdict: paying more goes with
  winning more (r with points +0.89 in 2025/26, +0.71 without Barcelona and Real Madrid).
- **4.2**: per match, for and against in two tables, zones only where the figure tells clubs apart,
  one note for the rest. Goals stay as totals. xG per 100 and penalties never have a zone.
- **4.3**: corner habits against La Liga. Labels for own corners only: short, in-swing, out-swing,
  to the six-yard box. Espanyol 2026/27: 20.6% / 27.9% / 42.6% / 19.1% of 68.
- **Tipo de jugada icons** in 1.13 and 2.5 (`lab/PlayTypeIcon`), beside the name, from 360 px.
- **No block numbers** beside the titles, no A to E before the sections of Posesión.
- **Phones**: every table of the lab folds into blocks (`lab/StatTable`), 1.7 becomes a list, and
  the chapter bar keeps the open chapter in sight. No sideways scroll at 390 or 320 px.
- Checked: corner habits, 4.2 and 3.5 for five samples with SQL written apart, and the 535 corners
  of the Espanyol's matches against the blocks' own count: 0 different.

## 31 Dec 2026 — Laboratorio, stage 2: Resumen and Posesión

The author's review (WEB_REVIEW_VF R1, R2, R5 to R7, L1 to L10; DATA_LAB §9.8). Export of
`lab` and `vaep`: fields added, none changed.

- **0.2**: La Liga's table over the sample's own matches (`StretchTable`), beside the points / xP
  chart and the xGD chart; in a comparison, two tables over two full-width charts. Sarabia,
  J12-J17: 7th, 10 points, 9.3 xP, +1.1 xGD.
- **Chapter reading** at full width, with what the team does best and what costs it most, by zone.
- **0.6**: each venue against La Liga at that venue, with a zone. 0.3 ends on xG in open play and
  from set pieces.
- **1.7**: possessions that never settle, their shots, the commonest route to the final third.
  **1.17**, new: xG settled against xG fast, club by club. **1.10**: VAEP in the final third.
- **1.13**: shots by tipo de jugada with a zone and a link to their map. No zone for shots from
  penalties (r 0.15), counters (0.27) and plays with no arrival (0.31, 0.28 without the top two).
- Phones: 0.2, 0.6, 1.13 and 1.15 fit at 390 and 320 px without scrolling sideways.
- Checked: 33,120 club-match figures (both seasons) re-derived with separate SQL, 0 different.

## 30 Dec 2026 — Laboratorio, stage 1: table zones, who a sample is compared with

Site only, no export (DATA_LAB §9.7, WEB_REVIEW_VF I1, R3). Not the sequence lab.

- **Zones replace places** in every lab block: label and bar always, the 20 clubs behind
  "Ver detalle". `lib/lab/zones.ts`, `components/lab/Zones.tsx`. Each metric's reliability and
  spread are in `lib/lab/reliability.ts`, written by `npm run lab:reliability -- 1000 --write`.
- **The reader chooses the comparison**: the whole season (default) or the same matchdays.
  Home is always read against home, away against away.
- **0.7**: the rival's side says "cuanto menos, mejor". Best and worst are chosen by goals from
  the mean (0.05 at least, outside "Media tabla"), or "Nada destaca". Sarabia, J12-J17: best,
  the rival's passes and crosses (0.27 better); worst, failed touches (0.07 worse).
- **"Muy variable"**, new: carries against (0.26 pooled) and the value of tackles in 2.7 (0.14).
- **Stricter reliability** for the 15 metrics that only pass thanks to Barcelona and Real Madrid.
- **`lab.json` and `vaep.json` are fetched apart**: `equipo` and `comparar` go from 1.2 MB of
  HTML each to 23 KB, and share one download (222 + 37 KB gzipped).
- Checked: 36 zones (6 metrics, 6 samples) re-derived from silver with separate SQL, 0 different.

## 30 Dec 2026 — Plantilla: the goal view, per-90 KPIs, carries by length, danger in context

The author's review of screen 03 (WEB_REVIEW_VF J1, J2, J4 to J8). `schema_version` 4
(WEB_DATA §9.y); full export. PS-xG (J3) stays apart; its figure has a place in the goal view.

- **Goal view** (`player/GoalView`): thirds of the goal, goals of shots on target beside
  La Liga's rate, for every outfield player (Tiros, Campo / Portería); goalkeepers open on
  their own "Portería" with saves. Three thirds and no high / low split, because nobody has
  more than 10 on target in one third. La Liga 2026/27, no penalties: left 188 of 487, centre
  104 of 624, right 166 of 418.
- **KPIs** are per 90 or a rate, in ink, with the total under them and the league
  percentile as a coloured pill, read off the percentile cards. Squad ranks and the verdict
  cut-offs (`kpi_bands`) are gone. Full-backs show xA instead of aerial duels.
- **Carries** from 5 m, with a 5 / 10 / 20 m filter (10 by default), progressive in blue.
  Cabrera 2025/26: 4 progressive before, 60 of 10 m or more now.
- **Danger** says how much of La Liga's plays it beats, and the summary gives the share of
  "muy peligrosas" (La Liga's top 10%) and of plays ending in a shot beside the league's.
  Roberto 2026/27: 65 of 311 (21%) and 53 of 311 (17%), La Liga 10% and 10%.
- Pass map: drawn arrowheads, the completion % on each grouped arrow. On a phone the
  captions now say "ataca hacia arriba". The minutes gate is said in matches.

## 30 Dec 2026 — Lab: the metrics without a rank, one by one

Site only, no export (DATA_LAB §9.6, WEB_REVIEW_VF I4). New read-only check,
`npm run lab:reliability`: the split-half over both seasons, with the site's formulas.

- Without a rank: 18 of 87 → **14 of 86**. Ranked again: set-piece xG against and the
  shot rate after settling in the final third. High transitions loses its rank (0.33 in
  2025/26, 0.16 over both seasons).
- Removed: tackles won, regains played forward, regained within 5 m. New: tackles per
  10 minutes of rival possession, corners taken per match.
- Leads and deficits show the count ("17 de 30"). Each metric without a rank says why.
- Block 0.7: no rank for take-ons, set-piece deliveries and shots against.

## 29 Dec 2026 — Partidos: two new totals, the rival's view, progression by VAEP

The author's review of the match list and screen 02 (WEB_REVIEW_VF P2 to P5).
Export and site only; gold and the season totals are unchanged. Match, squad,
player and plays files re-exported in one run, both seasons (55 matches).

- **Totals**: "% Posesión", "%" on both shares, xT to 2 decimals. Two rows gold
  has no column for (`db.MATCH_OPEN_PLAY_SQL`, WEB_DATA §7.2), each with its
  definition on the page: **VAEP en juego abierto** (passes, crosses, carries and
  take-ons that are not a restart; no shots; mean 1.30 per team-match, 0.26 to
  2.89) and **Centros al área** (open-play crosses that enter the box from
  outside, completed / attempted; mean 2.3 of 10.0). The second replaces
  "Centros completados", which counted corners and free kicks.
- **Why that VAEP**, over 1,198 team-matches: every non-shot action is negative
  in 9% of them and mixes in fouls Opta logs twice; the set used never is.
  Also dropping whole set-piece plays gives almost the same order (r = 0.98).
- **Touches in the rival's box** ("Toques en área rival", gold's
  `touches_in_box`, mean 24.7), which makes the rows 20 and fills both columns.
- **xT surface, open play only** (30 Dec): it counted corners, so the corner
  zones came out darkest. Mean per team-match 1.44 → 1.17. The "xT generado"
  total and momentum still count everything.
- **Rival view**: a switch on the pass network, the passing flows and the xT surface
  (`match/SideSwitch`, `rival` in the match file), same queries, own attacking
  frame, the rival's colour, one scale for both sides.
- **Network names**: the known name when Opta has one, as in the chains (Gavi,
  Pedri, Urko González de Zárate), not the legal surnames.
- **Progression map**: open play only, top 30 by VAEP. Chipped passes (Q155)
  curved: 386 of the 1,650 arrows. Straight ones are "Resto de pases", not
  "rasos": of our 5,705 open-play progressive passes without Q155, 1,489 are
  launches (Q157) and 657 headers, which never carry it.
- **Colours**: xG for in green and against in red in the match-list strokes and
  the landing's xG stroke (whose line now changes colour at zero).
- **Checked**: totals, networks, flows, xT and the 30 arrows of the 55 files recomputed from
  raw qualifiers outside the export: 0 differences.

---

## 29 Dec 2026 — Temporada: a match filter, places instead of percentiles, a new trend chart

The author's review of screen 01 (WEB_REVIEW_VF T2 to T6). Overview files and
the league table's rows are unchanged; the profile's values and percentiles too,
except the metric that was swapped.

- **Match filter** (`SeasonFilter`, `SeasonBoard`): a coach, a half, any
  matchdays (a run or loose ones), home or away, combined. It changes the
  figures, table, trend, profile and player leaders, and travels in the address.
  The table is of the same matchdays; figures and profile are placed per match
  against the other clubs' whole season (at home or away when that is chosen);
  the leaders are of the choice alone; no place under 5 matches.
- **How** (`filter.json`, WEB_DATA §6.1): match rows plus each metric as a
  formula, summed in the page (`lib/data/seasonFilter.ts`). Two guards: the
  export stops if the formulas do not give gold's season, and the site does not
  build if the page's sums do not give the published one. 80 random choices
  checked against SQL: 10,378 comparisons, 0 different.
- **What it shows**: 2026/27, González J1 to J10 8 points (18th in those
  matchdays), xG −3.0; Sarabia J12 to J17 10 points (7th), xG +1.1. 2025/26, first
  half 34 points (5th), xG +5.8; second half 12 points (20th), xG −14.1 (20th).
- **Team profile**: the place in the league, coloured 6 / 8 / 6 like the KPI
  chips (`lib/rank.ts`), and a definition on every metric (`viz/DefinedTerm`,
  lifted from the lab). `defensive_line_height` replaces PPDA in Defensa. It and
  the pass shares by third are neutral: style, not merit. "Pases · campo propio"
  said half where the metric is a third: now "primer tercio".
- **Trend chart**: xG for (green) and against (red, dashed) as two lines instead
  of the mean difference, over a strip with each match's difference in bars; no xT
  switch. Not blue and red: Barça's colours.
- **Dropdown**: its panel moves back inside the screen on a phone.
- **Table**: GF and GC, hidden on phones.

---

## 29 Dec 2026 — The landing says what the site is for, and shows the lab

The author's mission text sets a new focus: fans first, the Laboratorio as the
value point. No data or export change.

- **Landing order**: purpose (the h1) and the way into the lab, beside the season
  in numbers (`SeasonFigures`); the author's reading beside the depth index; the Laboratorio on the spot,
  already comparing (`LabTeaser`); the latest match, now on a normal panel; the
  mission in short and the author. `SeasonHighlight` is gone (`SeasonReading`).
- **The reading moved** from the season page. Both texts rewritten and checked
  against `lab-matches.json`; their figures link to the page that shows them.
  Corrected on the way, 2025/26: 18 matches without a win (0-6-12, J18 to J35),
  142 days, not "más de 5 meses"; first win J36, 13 May.
- **Five levels**: Temporada, Partido, Jugador, Laboratorio, Método, from one
  place (`lib/levels.ts`) instead of five copies.
- **The lab leaves `/demo`**: `/{equipo}/laboratorio`, with `/equipo`, `/comparar`
  and `/secuencias` (the sequence lab), and "Laboratorio" in the nav. The old
  addresses are gone, with no redirect. `/comparar?comparar=vueltas|campo|temporadas|entrenadores`
  opens a ready comparison.
- **Phone menu** (`shell/SectionMenu`): under 840px the bar gains a menu button
  with Inicio and the five sections; before, it had only the name and the season.
- **`/metodologia#mision`**: the author's text, first section. The
  medallion paragraph of the landing moved to its data section.
- **Status line**: landing, season page and match list print the club's own last
  matchday (J17), not the league's (J23, a match brought forward):
  `lib/data/status.ts`.
- **2025/26 text**: the start was worth 26.3 expected points for its 33 (author's
  go-ahead to say it).

---

## 28 Dec 2026 — Own goals: no shot and no goal for the scorer, in gold and on the site

An own goal counts for the team that benefits and is not a shot for anyone. Gold
counted all 49 (24 in 2025/26, 18 in 2026/27, 7 in 2024/25) as the scorer's goal,
shot and shot on target. One definition now, in `gold_functions.sql`:
`is_own_goal`, `is_goal`, `is_shot` (GOLD_LAYER §4.5.2), read by gold and export.

- **Before → after**: exactly −49 goals, shots and shots on target per grain, no
  row added or lost. Espanyol 2025/26: shots 482 → 480, on target 157 → 155,
  against 522 → 521, set-piece goals 11 → 10; L. Cabrera 4 → 3 goals, José
  Salinas 1 → 0. 2026/27: shots against 237 → 235. 31 other club-seasons lose
  shots; 2 players lose a shot-creating action. xG, xT, phases, receptions and
  `play_type` are the same.
- **Outcomes**: `own_goal` (the scorer's chain) and `own_goal_for` (the chain of
  the team that benefits, 36 of them `turnover` before), GOLD_LAYER §4.1.3. The
  one-event scorer's chains leave `plays.bin` (22 and 17) and `short_chains`.
- **Team conversion and goals minus xG** no longer count own goals in favour.
  15 set-piece own goals are credited to nobody.
- **Site**: match files ship `own_goals[]`, `lab.json` `matches[].own_goals`
  (WEB_DATA §7.1, §10c). `OwnGoalMark` on the match map, match list, landing and
  block 1.14: the end of the team that benefits, the colour of the scorer's team
  (the author). The player page says nothing about them (the author). The export
  raises if a match's map and its shot total disagree.
- **Checked**: gates §9.5 hold; in the 55 published matches the map draws as many
  shots as the total says, and shots scored plus own goals are the score.
- **Not changed**: keepers' `goals_prevented`, `save_pct` and shots on target
  faced still charge own goals to them.

## 28 Dec 2026 — Lab: places over the sample's own stretch; own goals on the match page

- **Places (rule pending the author's decision).** A sample is ranked against every club over the same matchdays or
  venue, not the whole season; in a comparison each sample has its own place.
  Charts keep the whole season. Rule and measurements: `DATA_LAB.md` §9.5. New
  `league/{season}/lab-matches.json` and `vaep-matches.json`, fetched only for a
  sample shorter than its season. Checked: 69 places in each of 10 samples equal
  an independent count from the raw rows. Espanyol 2025/26, xP per match: 7th in
  the first half, 20th in the second.
- **Own goals** (Q28) were drawn as the scorer's goal, on the scorer's side.
  Now `own_goal: true` on the side they count for, and out of the shot maps.
  Content changed in 7 files only: matches 125, 580, 858, 2060, 4847 and
  players 2350, 2360. The export raises if goal markers and score disagree.
- Gold still counted them as the scorer's goal and shot: fixed the same day,
  entry above.

## 28 Dec 2026 — How VAEP is measured on the site

The author asked how the literature uses VAEP and approved the changes.

- **Plays rank by peak danger, not by summed VAEP.** New gold step
  `sequence_danger` → `peak_p_score` on `gold.sequences` and `gold.plays`
  (GOLD_LAYER §4.1.5). AUC for "ends in a shot" 0.923 against 0.902 for the sum.
  Exported as `danger`; `SCHEMA_VERSION` 3. Lists open sorted by it, with xT as
  the second option.
- **Outfield players: VAEP without shots**, in the leaders, the KPIs and the
  percentile cards (§4.6.11). Split-half 0.39 → 0.73. Percentiles: 17,742 rows
  unchanged, 905 moved to the new metrics.
- **Lab**: new block 0.8 (value by tipo de jugada against the league's same
  type), value per action in 1.16, cost per 100 losses in 3.5. What is too noisy
  to rank shows no place: DATA_LAB §8.6.

## 28 Dec 2026 — What happens between two actions of a chain

The chain pitch (`SequenceDetail`, everywhere through `ChainCard`) joins a jump
of 3 m or more with sparse dots, marks an offside pass with a flag, and words
the opponent's failed contests in the hover card and the action list. Data:
`actions[].offside` and `actions[].rivals` in the match, player and lab files
(WEB_DATA §7.3), both optional, nothing else changed. 1,175 of Espanyol's 5,081
chains had such a jump. The key drew a carry as dots; it now matches the pitch.

## 26 Dec 2026 — Carries hidden by an Attempted Tackle

`carries.py` paired two actions across an opponent's `Challenge` but not across
an `Attempted Tackle`, so the receiver's run was lost and the chain jumped on
the pitch. `TRANSPARENT_EVENTS` now holds both. Applied to the loaded matches as
an insert of the missing rows only (no reload), then VAEP, game state,
sequences, `VACUUM FULL`, gold and export. 599 matches:

- Carries 309,260 → **317,971** (+8,711); progressive 17,304 → 18,316; carry xT
  429 → 449. No existing event changed `sequence_id`, except two orphan
  `Attempted Tackle` rows that now sit inside a chain.
- `gold.plays`: 176,092 before and after, 280 with another `play_type`.
  `counter_attack` 2,627 → **2,504**: the added run lengthens the path, so
  directness falls below 0.75. Espanyol at Valencia 30'59" is one of them.
- `gold.pass_receptions`: 7,074 of 472,305 have another first action (the carry).
- Percentiles: same rows; carry metrics and `shot_creating_actions` move most.
- G5 reads 4.96 pp, above its 3 pp alert, before and after: not from this change.
- Stored carries lose the half-second of their midpoint clock (`second` is
  `smallint`), so a plain `vaep.py` backfill does not reproduce load-time VAEP
  (up to 0.056). The 25,033 VAEP rows updated here were scored with it restored.

Backup: `silver.events_backup_20261226`.

## 26 Dec 2026 — Lab: the last four placeholders

1.5 pass flows, 1.14 shot map, 3.4 counter-attack catalogue and 4.8 finishers,
on real data in both modes (`DATA_LAB.md` §9.4). `lab.json` 678 → 891 KB (new
per-match keys `shots`, `counters`, `aerials`, `flows`; every earlier value
unchanged), new `{season}/lab-open-plays.json` (662 and 346 KB, fetched on
demand). Checked: 480 and 208 shots, as in the 1.13 sums; 110 counter-attacks,
17 with a shot. The list and card of 4.7 moved to `lab/PlayParts.tsx`.

## 24 Dec 2026 — The sequence lab, demo

`/demo/secuencias` (`SEQUENCE_LAB.md`): draw a play on zones, filter it, see
Espanyol's plays and the 20 clubs on the same search. New export step `plays`
(81,719 plays, 810 KB for 2025/26) and `short_chains` in the match files; the
other blocks of the 55 match files are unchanged. Measured: how often a club
follows a path is a trait (split-half 0.85 on 9 zones, 3 steps), how those
plays end is mostly luck (0.15), so only frequency is ranked in general. The
JSON writer now refuses NaN.

## 24 Dec 2026 — Lab: coaches, and no verdict on the noisy metrics

The 18 metrics with split-half reliability under 0.3 print without rank or
colour and are out of "Dónde está la diferencia". `LAB_PERIODS` holds the three
coaches (48, 1 and 6 matches so far). `DATA_LAB.md` §9.3.

## 23 Dec 2026 — The lab on real data

- New export step `lab` (`src/export/lab.py`, `lab_totals.py`):
  `teams/{team}/lab.json` and `{season}/lab-set-pieces.json`. Contract:
  `WEB_DATA.md` §10c. No database change.
- `web/lib/lab/demo.ts` replaced by `data.ts`; ranks are counted against the
  other clubs instead of read off an invented normal curve. The five VAEP
  blocks now match the sample by `match_id`.
- Reproduces every La Liga 2025/26 figure measured for the lab before except
  the build-up reach (23.6 / 5.1% against 25 / 4.9%). Definitions settled,
  split-half reliability of the 87 metrics and what is open: `DATA_LAB.md` §9.
- Found on the way: `gold.team_match_stats.shots` and `shots_against` count own
  goals as shots (24 in 2025/26, 18 so far in 2026/27). Not changed.

## 22 Dec 2026 — Lab comparison: blocks relaid at full width

Detail: `md/DATA_LAB.md` §8.7. Comparison only: 1.15 a grid per sample, 1.8 and
1.9 two pitches side by side, 2.2 / 3.2 / 3.3 zone maps at full width. No data
change. **Sample B is mauve**, token `sample-b` `#9c4093` (was slate, Q8):
5.0:1 on panel, 4.7:1 on spot; OKLab distance to team blue 22 / 17 / 8 in
normal / deutan / protan vision (petrol `#0b7285`: 16 / 15 / 16, dropped as a
second blue). Protan is the weak case, so the A / B labels are not optional.

## 22 Dec 2026 — VAEP in the lab, and /metodologia

- New export step `vaep` (`src/export/vaep.py`): `teams/{team}/vaep.json` and
  `model/vaep.json`. Contract: `WEB_DATA.md` §10b. No database change.
- Lab demo: blocks 0.7, 1.16, 2.7, 3.5 and 4.4 on real data, plus a strip on
  the lab landing (`DATA_LAB.md` §8.6).
- `/metodologia` built and switched on in the nav, the landing index and every
  page's exits. Its spot panel walks one goal action by action with P(score)
  and P(concede) (`viz/VaepAnatomy`). New `viz/ClubScatter`. Neither has a
  `/demo` fixture card: the page is their only caller.
- Measured, La Liga 2025/26, 20 clubs, net VAEP without shots, keeper, fouls
  and deflections: correlation 0.93 with points (xG difference 0.91, xT 0.71)
  and 0.96 with xG difference. Not better at predicting: first half against
  second-half points 0.61, xG 0.63 (that split still counted fouls and
  deflections).
- Espanyol 2025/26: carries 18th for and 19th against; set-piece deliveries
  3rd for and 20th against.
- Found, not fixed: the model charges the fouled player (WEB_DATA §10b), which
  also reaches `vaep_per_90` on the player pages.
- `metricDefinitions.vaep.short` now names both halves, scoring and conceding.

## 22 Dec 2026 — Weekend update, 2026-27 up to match 4847 (+31 matches)

- Scrape: 31 new files (141 -> 172), 0 failed; matches of 4-21 Dec. Run from
  the agent's bash with the answers piped in by `printf`, browser headed
  (`!` gives the scraper no stdin; `py` no longer has Playwright).
- Squads: new snapshot `2026-12-21` with three clubs only, each complete
  (none closed as departed): Sevilla +4, Málaga +3, Espanyol +2.
- `load_matches` +31 (568 -> 599). Lineups `--reprocess` 599 ok. Before the
  new squads: 22 "player not found" warnings in 2026-27, **two of them PLAYED**
  (Málaga 20 Dec, Sevilla 19 Dec), so events waited for the squads. After:
  8 warnings, 4 unused substitutes (Athletic 1, Getafe 2, Celta 1); their
  squads were not downloaded, only bench rows are missing.
- Events loaded 31, failed 0 (893 shots scored), ~3 min; no NULL `player_id`
  on passes or shots. One pass per match without VAEP and ~1 goal in 10
  matches without xG, the same rate in every season. Sequences 31 matches
  (22 s). Gold full rebuild 828 s; `team_match_stats` 1,198 rows (2 x 599).
- Gates: G1 198,360 = 198,360; G2 goals 1,664, xG 1,597.77, shots 15,397
  symmetric; G3 goals and passes (578,901) reconcile, xG equal to 1e-6; G4,
  G8, G12, G16 (377 passes without a receiver), G17, G18 clean; G11 goals
  1,664 and minutes 1,295,339 both grains; G13 18,647 rows, 61 metrics. G6
  `save_pct > 1` 15 -> 19 (known, §9.7). **G5 4.96 pp**, still the open item.
- Export 113 files: 3 new Espanyol matches (4818 Alavés 2-2, 4832 Celta 1-1,
  4847 Valencia 0-2), the rest table, manifest, overview, squad and player
  files; older match files changed only in `generated_at`.

## 22 Dec 2026 — Lab demo: Marcador chapter filled out (5.7 to 5.11)

Detail and the measured tables: `md/DATA_LAB.md` §8.5. New file
`web/components/lab/GameStates.tsx`.
- **5.7** what changes with the scoreline (six traits, a dot per state; the
  chapter's spot panel, was 5.2); **5.8** % of matches ahead / level / behind
  by minute; **5.9** first goal → result; **5.10** tipo de jugada of the shots
  by state; **5.11** where it defends and recovers by state, own box marked.
- **Measured** (La Liga 2025/26, read-only): defensive actions in the own box
  per 90, ahead / level / behind: league 23.2 / 19.5 / 14.0, Espanyol 26.5 /
  19.7 / 12.8. Espanyol's xGD per 90 ahead: -0.87, the league's lowest.
- The league marks of these blocks are measured; the team's figures are still
  invented. Nothing exported.
- **5.2**: under 270 minutes in a state the figures go grey (DATA_LAB §2.2).
- **5.5** (the author, same day): split into two charts, "A favor" (team ink) and
  "En contra" (rival ink), goals filled and xG outlined, each bar labelled, one
  shared scale per sample. It was four bars per band in one chart.

## 16 Dec 2026 — Lab demo: corners by side and swing, set-piece explorer (4.3, 4.6, 4.7)

Detail: `md/DATA_LAB.md` §8.4; definitions: `football-metrics` §5 "Corners".
- **Measured** (La Liga 2025/26, read-only): Opta's swing tag (Q223 / Q224)
  is on 96.5% of corners delivered into the box, 9% of short ones, so
  in-swing / out-swing is reliable.
- **4.3**: corners from the left / right in two halves, cerrado and abierto
  panels per side (delivery curves, mean arrow; share, xG per corner, shots,
  goals), short corners in one line; a favor / en contra switch.
- **4.6**: distribution and danger (xG per corner) over ten box zones per
  side, keyboard-reachable with a readout.
- **4.7**: set-piece explorer: filters, a list by xG or date, the play in
  `ChainCard` (rival ink for the opponent's).
- xG per corner is the whole play until the opponent has the ball
  (`gold.plays.xg`), segunda jugada included. Invented demo data only, drawn
  to agree with the 4.2 table; nothing exported. `CornerBox` removed.

## 16 Dec 2026 — Lab demo: fases del juego (blocks 1.7 and 1.15)

The phases of play get their own view in the lab, beside the tipo de jugada.
Detail and the measured league values: `md/DATA_LAB.md` §8.3.
- **1.7 "Flujo por fases del juego"**: a Sankey of open-play possessions (3+
  actions) through the thirds, asentada / rápida in each, where they end, and
  shot or not. Replaces the thirds pitch (`ThirdsPitch`, removed).
- **Hover on the Sankey**: a link or a box opens its distribution in a white
  readout under the chart ("Asentada en su tercio: adónde van" → 35 / 29 /
  36%); the links are keyboard-reachable (one tab stop, arrows).
- **1.15 "Huella de fases"**: share of possession time in the six zone × tempo
  phases, a 3 × 2 heat grid with league position per cell; under it a second
  grid, "Lo que rinde cada fase": % of the possessions through each phase that
  end in a shot and their xG per 100 (league: settled final third 2.28 vs fast
  1.69; Real Madrid and Betis get more from the fast phases).
- **Measured** (La Liga 2025/26, read-only): settled 47 / 48 / 42% in the own /
  middle / final third; own-third starts reach the final third 25% of the time,
  4.9% end in a shot. Invented demo data only; nothing exported.
- **Labels**: `lib/labels.ts` named the phase `attacking` "Ataque posicional",
  the same words as the tipo de jugada `positional` (CLAUDE.md: never share).
  Renamed, with the author's OK: `attacking` → "Último tercio",
  `fast_attacking` → "Último tercio rápido" (was "Ataque rápido"), following
  the other phases' pattern (Salida de balón / rápida, Zona media / rápida).
  Only shown as the fallback name of a chain with no tipo de jugada.

## 6 Dec 2026 — Plays and the tipo de jugada (live)

Spec, decisions and every measurement: `md/GOLD_PLAYS.md`.
- **Why.** The lab demo's "Tiros por tipo de ataque" listed the raw phases
  (segments), including flags that can never hold a shot as a segment, and the
  match page's ladder put penalties and short chains into "Ataque rápido".
  Measured per chain, "Ataque directo" took 51% of league xG, two thirds of it
  from chains that *started* in the final third: one attack cut into pieces
  by a defender's touch.
- **Gold.** New step `plays` (after `sequence_phases`): `gold.plays`, one row
  per play with `play_type` (eleven values), `xg` (Σ) and `xg_play`
  (1 − Π(1 − xG)), and the segunda jugada figures; `play_id`,
  `play_chain_number`, `is_second_play` on `gold.sequences`. Invariants in
  the step abort it if shots, xG or coverage fail to reconcile.
- **Dry run** (whole step in a transaction, rolled back): 83 s, invariants
  pass; 2025/26 112,313 plays, Ataque posicional 30.4% of xG, Ataque directo
  24.4%, Córner 14.4%, Penalti 10.7%; 21,052 sequences are a segunda jugada.
- **Export.** `sequences[].kind` = the play's `play_type` (the export's own
  ladder and its `direct_long` recompute are removed); new additive
  `sequences[].second_play`. Web: new `sequenceKind` labels, "Segunda jugada"
  on the chain card and list row, lab blocks 1.13 / 2.5 by tipo de jugada.
- **Live run, same day.** Full `build_gold` 630 s (the `plays` step 60 s),
  568 matches: gold.plays 167,043 rows; sum of `chain_count` = 188,095 =
  gold.sequences, no NULL `play_id`; play shots 14,499 = team shots; Σ xg
  1500.3, Σ xg_play 1468.6, segunda jugada xG 473.5. The 2025/26 split equals
  the dry run to the decimal. Gates G1-G4, G6-G8 hold (G6 save_pct > 1: 15,
  known, §9.7); **G5 reads 4.93 pp**, still the open item of 11 Nov (4.98),
  untouched by this change. Export: 110 files, no old `kind` key left, 571
  exported chains with `second_play: true`. `/demo/jugador`'s fixture moved to
  the new keys (and its `ball_recovery` trigger, never a trigger key, to
  `recovery`); all 119 pages build with no unresolved label.

## 2 Dec 2026 — Weekend update, 2026-27 up to match 4243 (+22 matches)

Squads were skipped on purpose (not downloaded this weekend).
- `load_matches` +22 (546 -> 568); lineups `--reprocess` 568 ok. **8 "player
  not found" warnings, 6 players** (Espanyol 1, Getafe 2, Sevilla 3). All six
  are **unused substitutes** (no events), so no NULL `player_id` on any action;
  only their bench rows in `match_lineups` are missing until squads are loaded.
- Events loaded 22, failed 0 (617 shots scored); sequences 22 matches; gold
  `team_match_stats` 1,136 rows. Gates G1-G4, G8, G11 hold (goals 1,555, xG
  1,500.25, passes 547,796); G6 `save_pct > 1` 8 -> 15 (known, §9.7).
- Export 110 files; the diff also carries the uncommitted `flows` field
  (`src/export/pass_groups.py`) on every match file.
- `weekend-update` skill: step 3 now classifies each "player not found" as
  used / unused and names the club to download.

## 13 Nov 2026 — Laboratorio demo, second pass (author's review)

All on `/demo/laboratorio` (invented data, not linked from the nav).
- **Landing + two pages.** `/demo/laboratorio` is now a chooser (cards:
  Análisis de un equipo, Comparar dos muestras, Laboratorio de secuencias as
  "Próximamente"); `/equipo` reads one sample against the 20 clubs, `/comparar`
  is the A/B page with the ready-made comparisons. The old single page with a
  "La Liga / Otra muestra" switch is gone.
- **Docked nav.** `PillNav docked`: a full-width bar fixed to the top for the
  lab pages (DESIGN.md "Navigation"). The sample controls no longer stick;
  a thin strip (sample in one line + chapter tabs) sticks under the bar.
- **Multi-season samples.** A sample takes one or more seasons; named periods
  can cross a summer (demo: "Entrenador A" = 2025/26 + J1–6 of 2026/27).
  "Elegir partidos" lists each season with Todos / Ninguno / Ocultar.
  League reference on the team page: the 20 clubs over the same seasons.
- **Charts.** Scatters show club crests on the team page (A/B dots when
  comparing). "El camino de la temporada" is cumulative points vs cumulative
  xP vs league pace with a result strip (team), or running points per match
  from match 3 of each sample (comparison). 1.7 is a thirds pitch (a bar per
  third, a shot bar by the goal); 1.8 and 1.9 are lane pitches (one third,
  five lanes, a bar per lane on the crossing line). Home / away is a 3×3
  matrix of cards with a verdict accent against the league's venue mean.
  The style fingerprint has a colour key (blue = style trait, no verdict).
- **Definitions on hover / keyboard focus** (Escape closes); the "Mostrar
  todas las definiciones" switch is removed.
- `Pitch` gained an optional `viewBox` (crop to part of the pitch).
- Checked: typecheck, build (117 pages), Playwright at 1440 and 390 px: no
  horizontal overflow, no page errors (one 404 that `/demo` also logs).

## 12 Nov 2026 — Pass groups on screen 03; open-play pass network

**Pass groups.** The player map's Pases and Progresivos modes open on
"Grupos": the season's five most repeated kinds of open-play pass, one arrow
each; a click shows that type's passes. Replaces "the 150 most recent / the 60
best" as the first view (the raw map stays under "Todos").
- Method (`src/export/pass_groups.py`, tests in `tests/test_pass_groups.py`):
  k-means on `(x, y, 2·dx, 2·dy)`, fixed seed, best of 10; top 5 with mean
  arrow ≥ 0.75 of the members' mean length. Prototype first on Cabrera (CB),
  Urko (MID), Dolan (W): on raw end points two of Dolan's groups were 2 m stubs
  of 12 m passes (coherence 0.48); direction ×2 lifted the shown groups to
  0.80–0.99, and the floor skips the clouds left (2 of Dolan's, 78 and 71 passes).
- Cabrera 2025/26: top 5 cover 940 of 1,445 open-play passes (65 %), the fifth
  his long ball over midfield (120, 48 % completed); progressive 294 of 376
  (78 %). Dolan's crosses: 68 passes, 25 % completed.
- 20 of 25 Espanyol 2025/26 players get pass groups (≥ 100 open-play passes),
  13 progressive groups (≥ 60). +~11 KB per player file. A 3-match filter on
  Cabrera recounts to 22 / 23 / 14 / 9 / 10 = 78 of 111, equal to a count from
  the file.

**Pass network: open play.** `NETWORK_EDGES_SQL` reads `gold.pass_receptions`
(`restart IS NULL`) instead of a match-wide `lead()` over `silver.events`.
Over 88 Espanyol matches: 1,986 → 1,861 drawn XI edges, 17,181 → 15,311
passes on them; 177 edges dropped, 52 added. Match 3676: 31 → 31 (a
keeper–defender edge of 5 goal kicks gone). Caption says "en juego abierto".

## 12 Nov 2026 — Passing flows on screen 02

New block mode: zone-to-zone **passing flows**, player-agnostic, beside the
pass network (switch "Red de pases / Flujos"). Motivation: in Espanyol v
Deportivo (match 3676) the wingers swapped flanks mid-match, so their network
nodes averaged into the middle.

- Definition: completed open-play passes from `gold.pass_receptions`
  (`restart IS NULL`), start zone → pass-end zone, pairs with ≥ 4 drawn
  (`PASS_FLOW_MIN_PASSES`). Export key `flows` (WEB_DATA §7.1), additive.
- Match 3676: 465 completed passes in silver, 464 with a resolved receiver,
  422 open play (27 throw-ins, 9 free kicks, 3 goal kicks, 2 corners,
  1 kick-off left out), 53 same-zone, 165 directed pairs, **30 drawn**;
  the page draws 30.
- Over Espanyol's 50 match files: median ~12 arrows, max 35, one match with 0
  (988, 126 open-play passes; the empty note shows).
- ~3.3 KB per match file. Shipping all pairs would have cost ~36 KB on a
  ~480 KB file, so only drawn pairs ship.
- Component `viz/PassFlows` + `match/NetworkFlows`; `ZoneGrid` exported from
  `ZoneHeatmap`; new fixed-size marker `viz-arrow-flow` in `VizDefs`.
- Found on the way: the pass network counted restarts and lost contested
  receptions; fixed the same day (entry above).

## 11 Nov 2026 — Weekend update: 2026/27 up to 546 matches (+10)

Repo moved from OneDrive to `C:\Users\Usuario\dev` before the run; the `.venv`
and `.env` worked unchanged. Squads were **not** refreshed (the previous
snapshot, 2 Nov, was kept): lineups loaded with 0 "not found in DB" warnings
for 2026/27, so no new arrival was missed.

- Scrape: 109 -> 119 match files. `load_matches` inserted 10.
- Events: loaded 10, failed 0, 278 shots scored. Sequences: 10 matches,
  19,082 events. Gold full rebuild 539 s.
- Gates: G1 180,621 = 180,621; G2 1,092 rows (2 x 546), goals 1484 = 1484,
  xG and shots symmetric; G3 goals 1484 and passes 525,523 reconcile (xG
  differs at 1e-4, the known float4 artefact); G4, G7, G8 clean (counter-attack
  sequences 2,426); G6 a-e 0, f (`save_pct > 1`) 15, up from 8.
- **G5 open:** mean gap between clock-based possession and pass share reads
  4.98 pp (doc baseline 2.01 pp on 458 matches; rule of thumb: > 3 pp means
  raise the one-second floor). Not yet split by season.
- Export: 108 files, only one new (Espanyol match 3676). Older match files
  changed only in their generation timestamp.

## 3 Nov 2026 — Season menu in the nav, a landing per season

At the author's request. The nav's season pill opens a menu of seasons on every
page (`shell/SeasonMenu`), replacing the pills under the h1 of Temporada and
Partidos. It keeps the section; a match goes to Partidos and a player to
Plantilla. The landing moved to `components/landing/LandingPage` and gained
`/{equipo}/inicio/{season}` for the seasons `/` does not show; only seasons with
a match played get one. The site name is marked as current on the landing. The
leader title "Conducciones al último tercio" became "Conducciones al últ.
tercio", to stay on one line.

## 3 Nov 2026 — Player page: photos, date of birth and height

`silver.players`: `date_of_birth` 0 → 38 and `height_cm` 0 → 37 of the 38
players with a published page (the other 1,355 rows stay empty; Alejandro
Santiago's Transfermarkt profile lists no height). Values read from each
profile, kept in `sql/seed/player_bio.sql` (idempotent, second run updates 0).
Re-export: 107 files, and compared with the previous commit the only changes
are `generated_at`, `player.date_of_birth`, `player.age` and `player.height_cm`.
`preferred_foot` stays ours, from events; it is NULL for 5 of the 38.

Photos: `python -m src.export.player_photos` reads the author's originals in
`web/resources/players/{player_id}.{png,jpg,jpeg,webp}` and writes
`web/public/players/{player_id}.jpg`: flattened on white (the originals mix
cutouts and white grounds), trimmed to the player, at most 800 × 1100. 27
photos, 1.9 MB served, from originals of up to 3 MB each. 26 of the 38 players
with a page have one; the 27th is Gorosabel (1794), in the 2026/27 squad with
no minutes yet. The card crops from the top so a head is never cut. The
originals (48 MB) are gitignored; only the served copies are committed.

The bio grid wrapped a date as `24/01/199` / `2` once dates existed: its
column gap went from 20 to 12 px and the date no longer wraps.

---

## 2 Nov 2026 — Weekend update: 2026/27 to match 2600 (+40 matches), `weekend-update` skill

Data: 496 → 536 matches. Scraped 40 new match files, loaded squads
(snapshot 2026-11-02, 20 clubs), matches, lineups (0 unresolved 2026-27
players), events (40 loaded, 0 failed, 1,113 shots scored), sequences (32 s),
gold (536 matches, 177,315 sequences, 1,072 `team_match_stats` rows, ~10 min,
not the ~5 min the manual says) and the export (107 files; 4 new Espanyol
matches and 4 new players). Gates G1–G4 hold; G3's xG reads 1410.0 vs 1410.1
only because `xg_for` is float4 (unrounded 1410.0460 vs 1410.0457).

Fix: `close_squad_entries` (`src/silver/squads/db.py`) used `execute_values`
on an `UPDATE` with four placeholders; psycopg2 rejects it, and the path only
runs when a player has left a squad, so the first snapshot with departures
crashed (rolled back, nothing written). Now a plain `cur.execute`.

New skill `.claude/skills/weekend-update`: the order, the scraper values, the
checkpoints and the Windows traps (Store `python` stub, `PYTHONIOENCODING`,
PowerShell BOM on piped input, squad files that are JSONP or missing).

## 2 Nov 2026 — Player page review: KPI verdicts, map legend filter, filter clear

- **KPI verdicts on the profile card** (author's review). Each KPI figure is
  good green / bad red / ink against the league peers of the player's role,
  the percentile cards' tiers (≥ 70 good, < 45 bad). The export ships cut-offs,
  not a percentile (`kpis[].band`, `player_percentiles.kpi_bands`: same peer
  pooling and 25 % minutes gate; a total compared per 90), so a match-filtered
  figure is judged too. Totals now also carry `squad_rank` / `squad_n`; a
  squad lead (rank 1 of ≥ 3) shows a good pill "1.º del equipo". The first KPI
  is no longer team blue. Read-only before/after over the 47 player files:
  only `band`, `squad_rank`, `squad_n` changed. 2025/26: 12 good, 20 middling,
  36 bad, 32 unranked (under the gate); 2026/27: 22 / 14 / 28 / 24.
- **Event map legend filters** (`player/EventMap`), as on the match maps:
  passes progressive / rest / failed; progressive and carries completed /
  failed; key pass / assist; receptions progressive / rest / in the box; shots
  goal / on target / off target; defence won / lost. Heat zones never filter.
- **Match filter "Desmarcar todos"**: clears every box as a draft (the page
  cannot draw an empty selection); the first tick becomes the selection.
- **Club colour on the latest-match spot panels** of the landing and match
  list (`rivalStyle` on the section). `lib/clubs.ts` now measures text against
  spot, the darker of the two grounds.
- **Villarreal crest** supplied; all 23 clubs have one.

## 2 Nov 2026 — Club crests and colours (WEB_PLAN §10.1)

- **Crests.** 22 of 23 clubs supplied by the author, all checked against
  their file name. Two were renamed to the database abbreviation
  (`mall.png` → `mll.png`, `ryo.png` → `ray.png`); **Villarreal is missing**
  and shows a colour chip. Originals moved to `web/resources/crests/`; new
  `python -m src.export.crests` trims and scales them to 128 px into
  `web/public/brand/crests/` (2.2 MB → 0.4 MB, 7–27 KB each).
- **Colours.** `CLUB_COLOURS` in `src/export/config.py`, the author's seven
  changes (RSO, ALA, GET, CEL, OVI, DEP, MAL) plus the rest as proposed.
  The export fails on a club without one.
- **Export (additive, schema 2).** `table[].color/crest`,
  `matches[].opponent_color/opponent_crest`, `match.home|away.color/crest`.
  Read-only before/after over all 99 files: only those eight keys added
  (45 match files, 2 overviews, 40 table rows), no other value changed.
- **Site.** New `shell/Crest` in the league table, form strip, match list rows
  and the match h1. On the match page the opponent's colour replaces
  `--color-rival` for every chart; new token `--color-rival-ink` carries a
  text-safe shade (`lib/clubs.ts`, 4.5:1 on panel) for the player-box
  abbreviations and the momentum name. Footer: "Los escudos pertenecen a sus
  clubes." DESIGN.md: Identity / Verdict exception and "Club identity".
- **Known limits.** Valencia and Real Sociedad (2.7:1) and Villarreal (3.0:1)
  are below 3:1 on panel as marks. The landing, the match list's latest-match
  panel and the form-strip / match-list xG strokes keep marker red.

## 2 Nov 2026 — Sequence pitch hover; row titles fixed

- **Hover cards on the sequence pitch** (author's request). `viz/SequenceDetail` now
  owns its <svg> (as `PassNetwork` does, since `<Pitch>` is `role="img"`) and
  makes every action a keyboard-reachable button with the shared white
  `HoverCard` and an `aria-live` line; its own dark tooltip is deleted.
  `SequenceParts::ChainCard` passes `describe` (words in `labels.sequenceHover`):
  action · clock, player (shirt), completed / failed · metres forward or back
  · shot xG, "Inicio:" on the first action, "Final:" on the last, "Acción n de N".
  Match and player pages both get it.
- **Bug: list rows were titled by `primary_phase`, not `kind`.** The export has
  written `sequences[].kind` since 21 Sep 2026, but `MatchSequence` in
  `web/lib/data/types.ts` lacked the field and `lib/data/sequences.ts::sequenceEntry`
  never copied it, so `chainName` always fell back to the phase ("Zona media",
  "Salida rápida"). Field mirrored and copied; match 1008 now reads 19 Ataque
  posicional, 19 Ataque rápido, 15 Juego directo, 13 Salida de balón,
  3 Contraataque, 1 Saque de banda directo. No data change.

## 1 Nov 2026 — Match page review: hover cards, legend filters, interactive momentum and network

- **`viz/HoverCard`** (new): a white floating card beside the hovered mark,
  on the three match maps, the player's event map, momentum and the pass
  network. The readouts stay.
- **Momentum** is a client component: goals and sub groups are buttons
  (roving tab stop, arrows) with a card: scorer, running score, shot xG;
  who came on and off.
- **Pass network** owns its svg (PitchLines) and is a client component:
  every pair and player is a button; a pair's card gives passes, each
  direction, key passes and assists; hovering dims the rest.
- **Legend as filter** on `MatchMap`: quiet buttons, "Clic para filtrar" hint,
  one category at a time. Shot legend now icons (side, gol, a puerta, fuera
  o bloqueado) instead of the sentence; "A puerta" includes goals.
- **Export**: `momentum.markers[].off_name`, `network.edges[]` per-direction
  passes / key passes / assists (WEB_DATA §7.7). Re-exported: 99 files,
  additive only.
- WEB_PLAN §10.1: the crest and club-colour plan, paused for the author's
  files.

## 1 Nov 2026 — Season page review: form strip and trend

- **Form strip** (`season/FormStrip`): the xG difference moved above the bars
  at 18px/600; the xG-for bar is `good` green (was team blue); chalk
  hairlines between matches. Legend label says "verde".
- **Trend** (`season/SeasonTrend`): bars 0.56 -> 0.3 of a column (cap 40 ->
  14), rolling line 3 -> 2px, end dot 11 -> 8px, area between the line and
  zero shaded in team blue at 0.14.

## 1 Nov 2026 — Landing review, first pass

- **xG stroke** (`landing/XgStroke`, season panel and index thumb): stroke
  thinned (lead 3.5 → 2, thumb 2.5 → 1.5) and the area to zero shaded like
  `Momentum` (team 0.28 above, rival 0.22 below, via `divergingAreaPath`).
- **Partido row dek** is "Todos los partidos, con mapa de tiros y momentum"
  instead of a count summed over both seasons; the same row in every page's
  exits uses it too.
- **Quién está detrás** is two paragraphs that lead with the data platform:
  PostgreSQL, the medallion layers (bronze / silver / gold), idempotent loads,
  a schema that takes a new season or competition unchanged.
- **Shot legend** on both spot panels (landing, match list) is the new
  `matches/ShotLegend`: marks plus one or two words, right-aligned under the
  pitch, replacing the sentence list in the left column. Labels
  `legendTeam` / `legendRival` / `legendSize` / `legendUnlinked` removed.

## 24 Oct 2026 — Redesign finished: /demo moved, the handoff world deleted

- **/demo** and **/demo/jugador** moved to `app/demo/` in Pizarra (pill nav,
  panels, footer). `/demo` now shows the components the live pages use:
  `MatchMap` (shots, progression, defence), `ZoneHeatmap`, `PassNetwork`, a
  chain with its list (`sequences/DemoSequences` on `SequenceParts`, on the
  spot), `SeasonTrend` (new fixture `demoTrendRows`, replacing the two rolling
  series) and `Momentum`.
- **Deleted**: the `app/(handoff)/` route group and its layout; the handoff
  viz components `ShotMap`, `DefensiveActions`, `ActionArrows`,
  `ProgressionArrows`, `HoverCard`, `HeatSurface`, `SequenceTraces`,
  `SequenceBrowser`, `SequenceLegend`, `RollingArea`, `Legend`,
  `MetricToggle`; the shell's `Masthead`, `Footer`, `PageHeader`,
  `SectionHead`, `Narrative`, `SeasonSwitcher`; the handoff tokens, type
  scale, radii and `.card` / `.eyebrow` / `.label` / `.dek` in `globals.css`;
  the Outfit, Figtree and DM Mono faces in `layout.tsx`; the `.pizarra-viz`
  adapter; dead labels (`home`, `match`, eyebrows, the handoff's hover and
  axis strings); `md/REDESIGN_HANDOFF.md` (it asked to be deleted when
  `(handoff)` was empty). Types moved: `SequenceEntry` to
  `lib/data/sequences.ts`, `XtCell` to `lib/viz/pitch.ts`; fixtures typed on
  `MapShot` / `MapProgression` / `MapDefence`.
- **Charts on Pizarra tokens directly**: `Pitch`, `ZoneHeatmap`,
  `PassNetwork`, `SequenceDetail`, `Momentum`, `VizDefs` (arrowheads
  `viz-arrow-team` / `viz-arrow-slate`). Their ground colour comes from
  `--viz-ground`, set by `bg-panel` / `bg-spot` / `bg-white`. Momentum's
  `--viz-*` hooks folded into fixed Pizarra values.
- **Superseded**: the design handoff `README.md` (banner), `README-PLAYER.md`
  (look superseded, data contract kept). Updated: `DESIGN.md`, `CLAUDE.md`,
  `.claude/rules/web.md` (one world, the keyboard rule), the
  `espanyol-viz-design` skill (authority, grammar rule 8, component
  inventory, catalog "Use" lines), `new-viz`, `web/README.md`.
- **Checks**: typecheck and build pass; every page (landing, season, match
  list, match, player, squad, /demo, /demo/jugador) at 1440 and 390 px: one
  h1, the board face, no text under 12 px, no console errors, no horizontal
  scroll (after a `min-w-0` fix on /demo's panels).

## 24 Oct 2026 — Squad + player (screen 03) moved to Pizarra

- `/{equipo}/plantilla/{season}` and `/{equipo}/jugador/{season}/{id}` left
  `app/(handoff)/`. Blocks and order kept (the author's preference from
  screen 02): header, toolbar (player picker, match filter), profile card
  beside the event map, percentiles, the sequence block; then Exits (Jugador
  current) and BoardFooter. `PlayerRoute` is the Pizarra shell.
- **Header**: two-line h1 (name; position and shirt in team blue), age and
  minutes, the status corner. **Dropdowns** (`shell/Dropdown`): tone pills,
  white panels with a hairline ring, no shadow. **Profile card**: panel,
  white name plate and team shirt chip over the photo block, bio in slate,
  the four KPIs as white cards. **Percentiles**: `PercentileCard` /
  `PercentileRow` now Pizarra (the screen-01 team profile drawing, shared);
  "↓" became "(menos es mejor)"; the utility chip a pill.
- **EventMap** rewritten: one SVG for all eight modes (no more `ShotMap` /
  `DefensiveActions` / black hover cards on this page), a white `aria-live`
  readout, and the match page's keyboard model: every mark and every heat
  zone a labelled `role="button"`, one roving tab stop, arrows, Enter opens
  the chain; delegated handlers. Colours per DESIGN.md (carries dotted team,
  assists thicker team with an end dot instead of gold, failed faint, rest of
  passes slate). Defence type filter as single-select pills. Vertical pitch
  under 640 px. Measured on Edu Expósito 2025/26: pases 150, toques heat 29
  zones, recepciones 128, tiros 44, defensivas 324, conducciones 37, pases
  clave 79 marks; 0 unlabelled, 1 tab stop each; Enter on a shot opened its
  chain (fetched from the match file) under the "abierta desde el mapa" bar.
- **Sequences**: on the spot panel; `components/sequences/SequenceParts`
  (`ChainCard`, `SequenceList`, `MetricSwitch`) is now shared with screen 02's
  `MatchSequences`, and gained the marks key the handoff's `SequenceLegend`
  drew (missing from the first screen-02 pass). The player's nodes use the
  adapter's new `--viz-focus` (spot-line light blue) instead of gold.
- `/demo/jugador` (still handoff) wraps `PlayerView` in `.pizarra` until
  /demo moves; it shows two h1s meanwhile.
- **Checks**: typecheck and build pass; detect clean on the source files; on
  the URL one low-contrast flag on the decorative shirt numeral of the photo
  placeholder (aria-hidden, by design); no horizontal scroll at 390 px; no
  page errors.

## 24 Oct 2026 (later) — Screen 02 back to the handoff's distribution

- The author liked the Pizarra look but not the regrouped page. The page now
  keeps the handoff's blocks and order: header, momentum, totals beside the
  pass network, shot map beside the xT surface (2.1 : 1), progression beside
  defensive actions, the sequence block (chain large on the left, list on
  the right), player boxes, the reading last. The five figure cards are gone
  (the xG pair moved into the lead line); the spot panel is the sequence block.
- `MatchExplorer` split into `components/match/MatchMap` (one per map, same
  keyboard model and encodings: one tab stop per map, arrows, Enter opens,
  white `aria-live` readout, defence type pills) and
  `components/match/MatchSequences` (the spot). `SequenceLink` is back to
  carry a map click to the sequence block (and now exposes `ids`, so a map
  rings the mark whose chain is open). Measured on match 2060: 33 / 30 / 143
  marks, 0 unlabelled, 1 tab stop per map; a keyboard Enter on a progression
  arrow selected its chain and its list row.
- Checks: typecheck and build pass; no horizontal page scroll at 390 px.

## 24 Oct 2026 — Screen 02 (match) moved to Pizarra

- `/{equipo}/partido/{match_id}` left `app/(handoff)/` for `app/[equipo]/partido/`.
  Structure agreed with `/impeccable shape` ("reading first", "one map +
  switch"): h1 = scoreline (home first) + the result read against the xG in
  team blue; competition / venue / date / half-time line; match picker (tone
  pill) and "Todos los partidos" top-right; five raised figures (xG, xT,
  possession, shots with on target, big chances: club value in team, rival
  under it); the reading card when one is written; momentum; **the spot
  panel** `components/match/MatchExplorer` (one client island); totals; pass
  network beside the xT surface; the four player boxes; Exits; BoardFooter.
- **MatchExplorer**: Tiros / Progresión / Defensa switch (defence keeps the
  type filter as pills), the map on a spot-line pitch, a white `aria-live`
  readout instead of the black hover cards, the opened chain beside it
  (`SequenceDetail` + its numbers + "acción por acción" in words), and the
  110-chain list sorted by xT or VAEP. **Keyboard**: every mark is a labelled
  `role="button"`; one tab stop per map (roving tabindex), arrows walk the
  marks in match order, Home / End, Enter / Space opens the chain. Measured on
  match 2060: 33 / 30 / 143 marks, 0 unlabelled, 1 tab stop each (was 0 of
  523 reachable). Rival shots and unlinked marks are reachable and say why
  no chain opens. Replaces `MatchMaps`, `MatchSequences` and `SequenceLink`
  (deleted; the player page never used them).
- Encodings kept, colours remapped: shots as `ShotMap`; progression pass solid
  team, carry **dotted** team, failed at a third of the opacity (the handoff
  dashed failures, but dashes now mean carry); defence diamonds team-filled
  (won) / team outline (lost), line dashed slate. Totals: two-ink split bars
  (team / rival), sides named in the caption. Player boxes: coloured
  abbreviations, leader row white.
- **Chart adapter** `.pizarra-viz` (globals.css, transitional): remaps the
  handoff tokens the shared charts name (Momentum, PassNetwork, ZoneHeatmap,
  SequenceDetail, VizDefs) to Pizarra values inside the wrapper, so the player
  page keeps its handoff look. Momentum gained `--viz-*` hooks (opponent ink
  and opacity, label size, case, tracking) with the handoff values as
  fallbacks; its two rgba fills became the same colours as `var()` + opacity.
  Momentum keeps a min width of 820 px and scrolls inside its panel on a
  phone, so its labels stay legible.
- **Checks**: typecheck and build pass; detect clean on the source files; on
  the rendered URL one "tiny text" flag on the pass-network names (`fontSize
  3` is pitch units, rendered 12–15 px: false positive); no horizontal page
  scroll at 390 px; one h1. Known, inherited: pass-network names overlap in a
  crowded midfield.

## 24 Oct 2026 — Match list moved to Pizarra

- `/{equipo}/partidos/{season}` left `app/(handoff)/` for `app/[equipo]/partidos/`.
  Structure agreed with `/impeccable shape`: h1 (match count; the record in
  team blue), goals + xG line, season pills (they now switch the match list,
  not the season page), status top-right; the **spot panel holds the latest
  match** (result disc, scoreline, xG for–against with the net, every shot on
  a spot-line pitch via the new static `components/matches/MatchShots`, the
  primary pill to screen 02); then **every match as a whole-row link**, newest
  first (`components/matches/MatchIndex`): matchday · date · venue, opponent,
  result disc + score, a flat xG stroke pair on one scale (floor 2.0) with the
  values and the net in good / bad, and a 112 px pitch of Espanyol's shots
  from the match file (lg only). Exits (Partido current) and BoardFooter.
- Fields and encodings unchanged (the handoff row's plus the form strip's
  colours); the handoff's mono chips, borders and `pos`/`neg`/`faint` went.
  `matchList` labels rewritten (old eyebrow/title/dek/columns removed; the
  `homeShort`/`awayShort` keys other components use are kept).
- **Checks**: typecheck and build pass; detect clean on the source files and
  the rendered URL; no horizontal scroll at 390 px; one h1; rows reachable by
  Tab with the team focus ring and a full accessible name.

## 24 Oct 2026 — Pizarra revised after the author's review (landing + season)

- **Highlight panel**: the dark `night` panel (#16191F, lit inks) read as too
  heavy. It is now a light Espanyol-blue `spot` (#DFE7F4, 1.14:1 against the
  board) with the ordinary inks, on the landing (last match, chain pitch) and
  the season page ("Partido a partido"). No more black fills: primary buttons
  are team blue, hovers go to `team-deep` (#0C2D68).
- **Verdict colours back**: green / amber / red (`good` #17703F, `fair`
  #8A6414 as text and `fair-fill` #E0B33A as a fill, `bad` #B3261E) for
  percentiles (70 / 45 thresholds unchanged), positive / negative deltas,
  results and KPI rank chips. Blue stays for Espanyol, `rival` for the
  opponent's marks. DESIGN.md: "Identity / Verdict Rule" replaces "Two Inks".
- **Nav**: frosted and raised (white 78 %, backdrop blur, hairline ring,
  `shadow-float`), with a small team disc mark; it no longer vanishes over
  the white board. Active section on spot in team blue.
- **Season page**: the five figures are separate raised white cards with
  green / neutral / red rank chips (top six / bottom six); the reading has its
  own full-width card with a drawn quotation mark and two text columns from
  xl; "Partido a partido" holds two white sub-cards. The form strip gained an
  xG for / against bar pair per match. The two static rolling charts became
  `SeasonTrend` (client island): one bar per match plus the 5-match line, an
  xG / xT switch, and a readout of the selected match (hover, tap, or arrow
  keys; `aria-live`). `RollingArea` is back to its handoff-only form.
- **Checks**: typecheck and build pass; detect clean on the landing, and on
  both seasons except one advisory "shape-assembled illustration" on the
  trend chart (a false positive: those shapes are the per-match data bars);
  new text pairs 5.2–9.0:1; no text under 12 px; no horizontal scroll at
  390 px.

## 24 Oct 2026 — screen 01 (season) moved to Pizarra

- **Structure** agreed with the author through `/impeccable shape` ("reading
  first"): h1 with two facts (table position and points; xG-difference rank in
  team blue), the record line and season pills; a lead panel with the five
  figures and the authored reading (moved up from last place); the league
  table beside the page's one night panel, "Partido a partido" (form strip +
  the two rolling trends); team profile; leaders; numbered exits; footer.
  The page moved to `web/app/[equipo]/temporada/[season]/` (URL unchanged).
- **Same data and encodings**; colours remapped per `DESIGN.md`: zone bars
  team (Europe, 5th at 45 %) / rival (relegation); signed differences team /
  rival (ink on the club's own band, where rival on panel-deep is 4.2:1);
  percentile tiers team / slate / rival at the old 70 / 45 thresholds; form
  results as a team-lit disc (G), night-text ring (E), rival-lit disc (P),
  Spanish letters instead of W/D/L.
- **Shared parts**: `Arrow`, `PillNav` (new `active` prop) and `BoardFooter`
  (new `photoCredit` prop; off away from the photo) moved from
  `components/landing/` to `components/shell/`; new `components/shell/Exits`.
  `RollingArea` gained `tone="night"` (HTML labels at a real 12 px, fixed CSS
  height); `/demo` keeps the handoff tone. `PercentileCard`/`PercentileRow`
  in `TeamProfile.tsx` stay handoff for screen 03 until it moves.
- **Checks**: typecheck and build pass (103 pages); `impeccable detect` clean
  on the sources and on both rendered seasons; one `h1`; no text under 12 px;
  no horizontal scroll at 390 px; 45 tab stops, each form cell named in full
  ("Jornada 7, en casa ante Elche: derrota 1–3, xG neto +0.1…").
- **Open**: the 2026/27 reading (written at matchday 3) is shown as written,
  with its provenance line; the author rewrites it.

## 24 Oct 2026 — new visual world "Pizarra", landing rebuilt

- **Why**: the handoff look (cream paper, mono eyebrows, bordered cards) read as
  an AI template; critique of 22 Oct scored the site 24/40 with a P0 on the
  landing (a pipeline-status page, author unnamed). The author approved
  replacing the visual world. Branch `redesign/visual-world`; snapshot of
  everything before it: tag `pre-redesign-2026-10-23`, plus
  `.impeccable/archive/2026-10-23-pre-redesign/`.
- **World**: "Pizarra", the coach's tactics board. White enamel board, flat
  panels one tone step apart (no borders, no shadows), two inks (Espanyol blue
  `team`, marker red `rival`), one dark `night` panel per screen with lit inks,
  Hanken Grotesk, data drawn as round-capped strokes, floating pill nav, real
  stadium photo (Commons, Elemaki, CC BY 3.0, credited in the footer).
  Tokens in `web/app/globals.css`; system in `DESIGN.md`; landing contract in
  `.impeccable/surfaces/web-app-page-tsx.md`.
- **Landing `/`**: season highlight (headline = table position next to the
  xG-difference rank, both from data; figures; per-match xG stroke; "Ver la
  temporada"; byline with LinkedIn/GitHub) beside a numbered depth index
  (Temporada → Partido → Secuencia → Jugador → Método) with real thumbnails;
  the latest match on the dark panel, where hovering/focusing/tapping a shot
  draws its possession (vertical pitch on phones); author block; footer.
  Components in `web/components/landing/`. The old coverage cards became one
  status line.
- **Structure**: the pages still in the handoff world moved into the route
  group `web/app/(handoff)/` (URLs unchanged), which now owns the handoff page
  padding; the root layout lost it. `npm run build`: 103 static pages, same
  routes as before.
- **Accessibility on the landing**: one `h1`; shots are keyboard buttons with
  labels and `aria-pressed`; visible focus rings; text ≥ 12 px; all text pairs
  ≥ 4.5:1 (measured: slate on panel-deep 5.2, rival on panel 4.6, lit inks on
  night 7.8–8.0).
- **Open**: the 2026/27 season reading in `content/narratives.ts` was written
  at matchday 3 and is stale (now 7); not shown on the landing. Number locale
  still en-GB by choice. The other pages move over next (`md/REDESIGN_HANDOFF.md`).

## 22 Oct 2026 — screen 02 map → sequence link

- **Feature**: on `/{team}/partido/{match_id}` a click on a shot, a progression arrow or a
  defensive action opens its chain in the sequence block (selected, scrolled into the list,
  page scrolled to the block), as on screen 03. Progression arrows gained a hover card.
  `components/match/SequenceLink` + `MatchMaps`. Built in a cloud session (commit `5858a1a`).
- **Export**: `shots[].s`, `progression[].s` / `.minute` / `.player`, `defence.actions[].s`
  (index into the file's `sequences[]`, null for opponent shots and chains under three
  actions). `PROGRESSION_SQL` rewritten with aliases + `silver.players` join. `schema_version`
  not bumped (additive, optional on the site). WEB_DATA §7.1.
- **First real run** (22 Oct): 99 files, 11.8 s, no errors. Links over 45 match files: own
  shots 384/577 (67 %), progression 1,230/1,350 (91 %), defensive actions 2,720/5,998 (45 %).
  Match 70: 15/20, 29/30, 52/138 (the cloud estimate by coordinate matching was ~54).
- Checks: every non-null `s` in range; no opponent shot links; every linked row has an
  action at the same x/y (and minute, for shots and defence) in `sequences[s].actions`.
  Structural diff vs the previous export: only the new keys plus `generated_at`, no row
  reordered. `pytest tests/test_export_match.py tests/test_export_player.py` 15 passed.
  Browser on match 70: shot, arrow and diamond clicks open the right chain; xT ↔ VAEP clears
  the pin; player page link still works; no console errors.

## 17 Oct 2026 — screen 03 event map: hover on every mark, map → sequence link, heat or events

- **Hover**: every mark on the player's event map names its match (matchday, opponent, venue)
  and minute, plus its own facts (completed / failed and xT, xG, in the box). Heat zones give
  their count and share. New `viz/HoverCard`; delegated listeners via `data-i` / `data-zone`.
- **Link**: a click on a mark whose chain the page can draw pins that chain in the sequence
  block and scrolls to it (bar + "Volver a las 10 mejores"). Share of 2025/26 map rows that
  link: carries 100 %, receptions 97 %, passes 88 %, touches 87 %, shots 67 %, defensive
  actions 45 % (most are in the opponent's possession; shots miss on penalties and direct free
  kicks, chains under three events).
- **Heat / events switch** on Toques, Recepciones, Defensivas. Defensive heat is binned on the
  site with `zoneId`, a copy of `gold.zone_id`.
- **Export, `schema_version` 1 → 2**: every map row gains `minute` and `s` (index into
  `sequences.index`); `maps.touches` + `touch_types` added; `maps.progressive_receptions`
  replaced by `maps.receptions` (every reception, flags progressive / in box). Player files
  2025/26: 2.6 MB → 3.5 MB. Full re-export: 99 files, all at version 2.
- Side fix: the `DefensiveActions` tooltip sat lower than its mark by the chip row's height
  (positioned against a wrapper that included the chips); it now has a pitch-only wrapper.
  Affects the match page too.
- Checks: `tests/test_export_player.py` 12 passed; `npm run typecheck` and `npm run build`
  (103 pages) clean. **Not yet looked at in a browser.** README-PLAYER "Review of 17 Oct 2026".

## 16 Oct 2026 — screen 03 review: Plantilla tab, match filter, picker, match-page visuals

- Plantilla nav item live; `/{team}/plantilla/{season}` = first squad player's page.
- Player file is per match: `matches[]` (bio counts + `kpi_parts`), map rows tagged with `m`
  and uncapped, `sequences.index` + season top `entries` in match-file format. Written compact
  (no indent): 3.1 MB → 3.7 MB for 47 files (indented it was 9.8 MB).
- Check in the export: per-match KPI and bio sums reproduce gold's season values for all 47
  players. Cross-check: 14,525 index rows found in their match files with equal xT and VAEP.
- Visuals moved to the match page's components and weights; sequences use `SequenceBrowser`
  with a gold focus node. README-PLAYER "Review of 16 Oct 2026".

## 15 Oct 2026 — screen-03 percentile spine, AM role, ground duels

The user's per-position sheet (`metricas_web.xlsx`) was reviewed metric by
metric and settled as four cards of six per role (README-PLAYER §4). Record:
`GOLD_LAYER §4.6.2a`, `§4.6.17`, gates G18 and G19.

- **Role `AM`** (`player_season_stats.role_group`): a midfielder with ≥ 30% of
  his touches in the final third. Slot-AM was 15 eligible players (2025/26),
  9 (2026/27); the role gives 27 / 23 (MID 70 / 64). Pools into MID under 20.
- **Ground duels**: won `Tackle`, lost `Attempted Tackle` + `Challenge` (no
  50/50 in Opta). `ground_duel_win_rate`: CB 55%, MID 43%, W/ST 36%.
- **New gold columns**: `shots_blocked` (3,194), `headed_shots` (2,108),
  `progressive_carries_into_final_third` (4,483), `passes_long_completed`,
  three reception counts from `gold.pass_receptions`, `matches_subbed_off`,
  and 32 generated per-90s / 5 rates on the season table.
- **`gold.percentile_metrics` reseeded** to the ranked spine (36 → 61
  metrics), with an attempt floor per rate (10; 20 for pass %). Percentile
  rows 12,412 → 13,936.
- **Build order**: `pass_receptions` now runs before `player_match_stats`.
- **Export**: `PLAYER_SPINE` (config), `player_percentiles.py` (ranking, 25%
  gate). Run with a 450 gate it reproduces gold 13,394 / 13,394 rows (G19).
  Not yet called by an exporter: `players/{id}.json` lands with screen 03.
- **Unchanged**: every pre-existing `player_match_stats` column (content hash
  identical before/after). The published export re-generated byte-identical
  apart from `generated_at`. The season table's old columns did hash
  differently from the 29 Sep build; the step is deterministic (rebuilt twice,
  identical), so the cause is silver edits since then (bio/label fields), not
  this change.

---

## State as of 29 Sep 2026

> Last updated: 29 September 2026

### Game state + xG own-goal fix (27–29 Sep 2026)

Silver columns, one gold table + view, four sequence columns, and a fix to xG.
Record: `md/GOLD_LAYER.md §4.8` and gate G17.

- **`silver.events.{home,away}_{goals,players}_before`**: the scoreline and
  players on the pitch *before* each event, by `(json_index, event_id)`.
  `src/silver/events/game_state.py`, run as events post-processing (NULL-state
  matches only; `--all` is a 30 s no-op when nothing changed). Own goals (Q28)
  count for the opponent. A Q32/Q33 card or a `Player retired` removes a player
  only if they were on the pitch (115 of 136 red cards count). The module
  refuses to commit unless every match ends on its `silver.matches` score
  (496/496, and half time 496/496).
- **`gold.match_game_states`** (2,463 segments of constant state, durations tile
  every period exactly) and the view **`gold.team_game_states`** (per team,
  with `score_state` / `numbers_state` labels). `gold.sequences` gained
  `start_goals_for/against` and `start_players_for/against`. Build step
  `game_states`, right after `ddl`.
- **xG fix** (`xg.py`): own goals were filtered out of the shot query, so
  `score_diff_at_shot` ignored them (451 shots in 37 matches off by 1–2). They
  now feed the game state and are dropped before scoring; the sort is
  `json_index, event_id`. The 38 own-goal matches were re-scored (max |Δxg| 0.077,
  league total 1164.52 → 1164.09) and gold rebuilt.
- **Gold `sequences` step planner guard**: `build_sequences.sql` opens with
  `SET LOCAL enable_nestloop = off`. After a `VACUUM (FULL, ANALYZE)` the
  planner re-scanned the underestimated `poss` CTE inside nested loops, which
  is quadratic (full build stalled past 20 min; now 184 s). `GOLD_LAYER §9.8`.
- **Lineup exits fixed (29 Sep 2026)**: pass 2c/d set `minute_out` on every
  red card, and `Player retired` was ignored. Every exit now applies only to a
  player on the pitch, and pass **2e** (typeId 20) records `exit_reason =
  'retired'` (CHECK widened). 20 stored rows repaired by
  `sql/fixes/20260929_match_lineups_exits.sql`: 4 subbed-then-sent-off, 6
  retired, 10 bench reds cleared. Gold minutes for the 10 who played: −255 in
  total. Verified: re-loading all 496 matches with the fixed loader reproduces
  every repaired row exactly. Gold rebuilt from `player_match_stats`; web
  export re-run.
- **48 missing lineup rows added (29 Sep 2026)**: players not yet in
  `silver.players` when their match was first loaded (pass 1 skips unknown
  players). New flag `load_match_lineups.py --reprocess` re-runs loaded matches
  and inserts only missing rows (48 in 35 matches, 13 of them played; 0 existing
  rows changed). Re-run it after loading squads late.
- **Export determinism**: four `src/export/db.py` sorts had ties and reshuffled
  between runs (progression by `xt`, pass-network edges by count, defensive
  actions by `json_index`, sequences by `xt`); each now ends on a unique key.
- Full re-run after all of the above: lineups → game state (unchanged) → full
  gold rebuild → gates → web export.

### Sequence view, third pass (20 Sep 2026)

Export and renderer only; silver and gold untouched. Record: `md/WEB_DATA.md
§7.5`. Every match file re-exported.

- **`start_kind`**: a `pass` start refined into `corner` / `throw_in` /
  `goal_kick` / `kick_off` / `free_kick` from the first pass's qualifiers —
  28% of all sequences were labelled "Pase". **`end_action`**: how a
  `turnover` (63% of sequences) lost the ball, from our last action, with
  failed passes split by sub-type. Both from qualifiers in the export; the
  gold CASE is the natural next step.
- **Shots end at `goal_mouth_y`** (present on every shot, off target too),
  not the goal centre. **`simplify()` is RDP** under the same 6-point budget:
  mean shape error 9.3 m → 4.1 m.
- `SequenceDetail`: start halo, end ring, regain diamond, HTML hover card
  (`ShotMap`'s pattern) with dimming; nodes 1.9 → 1.5.

### Sequence review, second pass (19 Sep 2026)

Seven chains flagged by eye on the deployed match pages were traced to the raw
events; full record in **`md/GOLD_SEQUENCES.md §6.6`**. Two data defects, both
fixed and rebuilt over the 458 matches (events → sequences → gold → export):

- **`carries.py` matched event names this pipeline never emits** (`BallRecovery`,
  `Shot`, `MissedShot`…), so no carry was ever synthesised after a ball
  recovery or keeper pick-up, nor before a shot. Also fixed: the carry clock
  averaged minute and second separately; and carries under **1 m** (21% of
  them, coordinate rounding) are no longer created (`MIN_CARRY_DISTANCE_M`).
  255,795 → **227,047** carries; non-carry rows unchanged.
- **Set-piece passes now open a sequence before the sandwich guard is
  consulted**, and **Q124 (goal kick)** joins Q5/Q6/Q107. 1,018 throw-ins and
  209 goal kicks had been absorbed into the possession the ball had left.
  150,990 → **152,217** sequences; every other event partitions identically.
- Gold: `ball_out` no longer requires the opponent to take the restart.
  Export/web: `Clearance` is its own action kind with a destination; every
  action ships a `type` key that the sequence view names on hover.
- **`sequence_id`s renumber on every full rebuild** (per-team counter). Quote
  kick-off time, not the id, when reporting a chain.
- Pre-rebuild snapshot: `silver.events_backup_20260921` (941,875 rows) — drop
  it once satisfied. The events pipeline has **no delete step**: to re-run it
  over loaded matches, `TRUNCATE silver.events, gold.sequences,
  gold.sequence_players, gold.sequence_phase_segments` first (not `DELETE` —
  see §6.6 on why that ran for 15 minutes).
- **After a full rebuild, `VACUUM (FULL, ANALYZE) silver.events`.** The reload
  UPDATEs every row several times (SPADL, VAEP, xG, foot preference) and the
  sequence pass once more, which leaves the heap ~3× its real size (2,525 MB
  vs 935 MB on 21 Sep 2026) and turned gold's `sequences` step from ~3 minutes
  into 32. The vacuum takes ~90 s, needs an exclusive lock and roughly the
  table's size in free disk.

### Sequence review applied (16 Sep 2026)

A full review of the sequence path (classifier → gold → phases → export → web)
produced one rule set and four gold changes, all applied and rebuilt over the
458 matches. Full record with before/after tables: **`md/GOLD_SEQUENCES.md §6.5`**.

- **Classifier** (`sequences.py`, always on, no flag): the sandwich exemptions,
  the regain start rules and the assist guard are now **owner-relative** (a team
  cannot regain the ball from itself; an opponent's mirror record between two of
  our actions is not a team change); a **failed take-on ends the possession only
  when the next on-ball action is the opponent's** (Opta: a failed paired tackle
  means "won the tackle but not the ball"; Q211 overrun always ends). 155,050 →
  150,990 sequences; opponent on-ball events inside a sequence 1,147 → 0;
  every assist now in its own team's chain. `--all` re-classifies every match.
- **xT** (`xt.py`): a failed pass or carry earns **0**. It used to get the full
  zone gain of its intended destination, which decided the "best sequences"
  ranking on the match pages (64% of the top 12 drew most of their xT from a
  pass that never arrived).
- **`gold.sequences`**: `end_x`/`end_y` from the possessing team's last action
  (the last event's coordinates are in the opponent's frame when it is theirs);
  four new `outcome` values — `retained`, `corner_conceded`, `foul_committed`,
  `interrupted` — split out of `turnover`; DDL constraint updated in
  `sql/ddl/gold_sequences.sql` (idempotent ALTER).
- **Phases** (`phases.py`): the zone a sequence ends in confirms itself, so a
  chain ending "pass into the final third, shot" gets its attacking segment.
- **Possession** (`build_team_match_stats.sql`): start-to-next-start clock
  attribution replaces the one-second-floor duration sum (`GOLD_LAYER.md §4.5.0`).

### Done
- Silver schema fully designed and operational for La Liga — all 10 tables
- **Seasons loaded: 2024/25 (47 matches), 2025/26 (380), 2026/27 (31 and counting) — 458 total.** 2026/27 was loaded on 5 Sep 2026 through matchday 3 plus one early matchday-6 fixture; re-run the full order in "How to Run Pipelines" to pick up later matchdays
- Data ingestion pipelines built for matches, lineups, squads, teams, players, events (carries + xT + SPADL mapping)
- SPADL columns (`spadl_type_id`, `spadl_result_id`, `spadl_bodypart_id`) added to `silver.events`; backfill via `python -m src.silver.events.spadl`
- **VAEP is live.** `vaep_value` / `vaep_offensive` / `vaep_defensive` are populated across all 458 matches (811,792 of 941,875 events; the rest are action types SPADL does not map). The previously shipped model was degenerate (`scores` AUC excluding goal actions **0.5222** — a coin flip; it had learned "was this a successful shot?"). It was retrained from scratch in a companion repo, Platt-calibrated on held-out Opta, and integrated on 11 Aug 2026: **0.7465** AUC excluding goal actions, `corr(vaep_offensive, xt)` **−0.1942 → +0.2605**. Backfill via `python -m src.silver.events.vaep`; consult the **`vaep-model`** skill before touching `vaep.py`, `_build_features` or `models/vaep/*.json`
- Possession sequence classifier implemented (`sequence_id`, `sequence_start`, `sequence_end`, `sequence_event_number`)
- Squad diff strategy live with `squad_snapshot_log` audit table
- Shot enrichment columns: `shot_play_pattern` (7-value enum from Q22/23/24/25/26/160/9) and `first_time` (bool from Q328)
- Foot preference enrichment: `preferred_foot` on `silver.players` (derived from Q20/Q72 counts) and `is_weak_foot` on `silver.events`. Runs automatically as post-processing inside `python -m src.silver.events`, alongside xG; `foot_preference.py` is the standalone backfill
- SPADL and VAEP are computed **inline** by the events pipeline (`include_spadl` / `include_vaep`, both default True). `src.silver.events.spadl` and `.vaep` are backfill tools for already-loaded rows, not part of the new-season path

### Gold Layer — COMPLETE: sequences, teams and players (5 Sep 2026)

The full gold layer is designed in `md/GOLD_LAYER.md`. **The operating manual is
`GOLD_LAYER.md §9`** — run order, validation gates, documented deviations and
troubleshooting. Read that before touching anything in `src/gold/`.

Built and populated over all 458 matches (counts below are the 458-match
snapshot; the 29 Sep 2026 rebuild over 496 matches is in `GOLD_LAYER.md §9.4`):

| Table | Rows |
|---|---|
| `gold.sequences` | 152,217 |
| `gold.sequence_players` | 449,415 |
| `gold.sequence_phase_segments` | 244,417 |
| `gold.team_match_stats` | 916 |
| `gold.team_season_stats` | 60 |
| `gold.player_match_stats` | 14,394 |
| `gold.player_season_stats` | 1,464 |
| `gold.player_season_percentiles` | 9,735 |
| `gold.formation_slot_positions` | 209 (seeded, generated) |
| `gold.pass_receptions` | 386,452 (22 Sep 2026, 496 matches) |
| `gold.match_game_states` | 2,463 (29 Sep 2026, 496 matches) + view `gold.team_game_states` |

```bash
# Append to the silver run order every weekend. Full rebuild, ~5 minutes.
python -m src.silver.events.sequences
python -m src.gold.build_gold
```

**Full rebuild is the intended posture, not a fallback** (§9.2): at this volume
it costs ~5 min and cannot leave rows computed under an old definition beside
rows computed under a new one. `--match-ids` is for fast iteration while
developing a query, not for the weekend run.

**The phase pass is a hard dependency of the team build**, not an enrichment:
without it `counter_attack_sequences` and `high_transition_sequences` are zero
league-wide, which looks plausible and is wrong. `build_gold.py` refuses to run
the team step if `gold.sequence_phase_segments` is empty.

**`gold.pass_receptions` (added 22 Sep 2026)** is one row per completed pass
with a resolved receiver: the reception point (pass end, `rx_zone_id`) and the
receiver's *spell* — their unbroken run of actions until a teammate acts or
the sequence ends — classified by `spell_end`. Opta records no receiver; the
rule is the next same-team event by `(json_index, event_id)`, skipping opponent
and administrative rows. Built by the last `build_gold` step
(`--step pass_receptions`, ~80 s). Definition, measured numbers and gate G16:
`GOLD_LAYER.md §4.7`.

**Player position comes from the Opta formation slot, not from
`match_lineups.position`** (which is `SUB` for every substitute) or
`players.position_raw` (4 values only). `gold.formation_slot_positions` maps
`(team_formation, formation_position) -> position, position_group` and is
**generated** from the measured mean `(x, y)` of each slot — regeneration
procedure and validation assertions in `GOLD_LAYER.md §9.6 deviation 10` and
gate G14. The build fails loudly on an unmapped slot rather than emitting a
NULL position.

**Two traps that will bite anyone extending this** (both in §9.5):
`sequence_number` is per **team**, not per match — ordering a match by it ties
every value and silently corrupts any `lag()`/`lead()`; and the percentile
build reads metrics via `to_jsonb(row) ->> metric`, so a typo in
`gold.percentile_metrics` yields NULL rather than an error. Gates G10 and G12
exist to catch exactly these.

**Pitch geometry is settled:** 6 strips × 5 lateral channels = 30 zones, and
**low `y` is the RIGHT flank** (839:13 on foot preference — GOLD_LAYER §4.6.0).
The `pitch-guide` skill was inverted and was corrected on 16 Aug 2026; skill,
GOLD_LAYER and `gold.pitch_zones` now agree. `gold.pitch_zones` is authoritative.

**`sequences.py` — Fix 0 + Fix A + Fix B applied 16 Aug 2026, all 427 matches
re-classified.** Diagnosis, worked examples and full before/after in
`md/GOLD_SEQUENCES.md §6`. The before/after table below is that 427-match
snapshot and is kept as the historical record; the 2026/27 matches loaded on
5 Sep 2026 were classified with the same fixes, bringing the current totals to
**458 matches / 858,297 events with a `sequence_id` / 152,217 sequences** after the
19 Sep 2026 pass (§6.6).

- **Fix 0 — determinism.** The classifier was **non-deterministic**: 11,766
  events share a `json_index` with another event in the same match (6,026
  `Carry`, 5,445 `Challenge`) and neither the SQL `ORDER BY` nor the pandas sort
  had a tiebreaker, so a re-run reproduced only 92.7% of stored `sequence_id`s
  with no code change. `event_id` is now the tiebreaker in both. Verified: a
  shuffled re-run now reproduces the stored columns exactly.
- **Fix A** — possession change is detected against the team that owns the
  running sequence, not the previous event.
- **Fix B** — gap closer: any on-ball action opens a sequence when none is
  running (contested events gated on `outcome = 'success'`, so a *failed* tackle
  never opens one).

Fixes A and B are **ON by default**; `--no-fix-a` / `--no-fix-b` reproduce the
old behaviour for A/B comparison only — never for a production backfill.

| | before | after |
|---|---|---|
| Events with a `sequence_id` | 782,251 | **821,278** |
| Sequences | 121,850 | **144,763** |
| Orphaned passes | 22,036 | **301** |
| Majority-flip sequences | 3,738 | **1,374** |
| Sequences with 6+ opponent events | 604 | **5** |
| Goals inside a sequence | — | **1,140 / 1,140** |
| Single-event sequences | 22,440 | 43,243 |
| Sequences per team-match | 142.7 | 169.5 |

The last two rows are the intended price of Fix B — recording brief possessions
that were previously invisible. Two consequences downstream: `possession_pct`
is clock-based, start-to-next-start, since 16 Sep 2026 (`GOLD_LAYER.md §4.5.0`;
the one-second floor it replaced is no longer needed), and style clustering
must filter `event_count >= 3` (§4.1.9), which now drops ~40% of rows.

Pre-fix snapshot kept in `silver.sequences_backup_20260816` (901,805 rows) —
drop it once you are satisfied.

Note `Ball touch` with `outcome = 'success'` is a *deflection* (Opta: "ball
simply hit the player unintentionally") and correctly does **not** end a
sequence; do not "fix" that.

### Future Scope
- Segunda Division (zero schema changes needed)
- Web visualisation on top of gold layer
- Sequence & phase clustering (unsupervised ML) — proposal and roadmaps in `md/SEQUENCE_CLUSTERING.md`
