---
name: football-metrics
description: >
  The project's metric glossary: what every football metric shown or computed
  here actually means, in one line each, and where it is computed (SQL helper,
  gold column, export key). Covers pitch regions, the event sets behind shots /
  touches / defensive actions, progressive passes and carries, key passes,
  assists, xA, big chances, SCA, receptions, duels, PPDA, field tilt,
  possession, xG / xT / VAEP, per-90, possession adjustment, percentile peer
  groups and minute floors, plus what Opta does NOT record (pressures, receiver,
  position changes).

  Use this skill whenever a metric name appears in a request, a design handoff,
  a chart legend, a percentile card or a SQL query: before exporting it, before
  labelling it on the site, before comparing it with an outside source, and
  ALWAYS when a design brief states its own definition (briefs are not the
  authority, and several already disagree with the repo; see §8).
---

# Football metrics: the glossary

One line per metric, then where it lives. This skill is an **index, not the
authority**. When it disagrees with the code, the code wins, and you fix this
file.

## 0. Authority order

1. **The SQL**: `sql/ddl/gold_functions.sql` (geometry helpers),
   `src/gold/build_*.sql` (every count), `sql/ddl/gold_*.sql` (generated ratios
   and per-90s).
2. **`md/GOLD_LAYER.md`**: §4.5.0 canonical definitions, §4.5 team metrics,
   §4.6 player metrics, §4.6.14 normalisation, §4.7 receptions, §4.8 game state.
3. **`md/WEB_DATA.md`**: how a metric is shaped for the site (export gates,
   scaling, keys).
4. **This file.**
5. **Design handoffs** (`web/design_handoff_espanyol_analytics/*.md`). These
   are layout authority only. Their metric definitions are the designer's
   placeholders. If a handoff says "≥10 m upfield", that's a question for the
   user, not a spec (§8).

## 1. Frame and regions

- **Metres, 105 × 68.** Silver stores Opta 0–100 scaled (`x*1.05`, `y*0.68`).
- **Every event is in the acting team's attacking frame**: `x = 105` is the
  goal that team attacks. To put an opponent event in our frame:
  `x' = 105 − x`, `y' = 68 − y`. The web export does this mirroring (WEB_DATA §3.1);
  components never flip.
- **Low `y` is the right flank** (839:13 right-footers in slot 2). Don't "fix" it.

| Region | Condition | Helper |
|---|---|---|
| Defensive / middle / final third | `x < 35` / `35 ≤ x < 70` / `x ≥ 70` | `gold.third(x)` |
| Penalty area | `x ≥ 88.5 AND 13.84 ≤ y ≤ 54.16` | `gold.in_box(x, y)` |
| Six-yard box | `x ≥ 99.5 AND 24.84 ≤ y ≤ 43.16` | — |
| PPDA zone | `x ≥ 42` | inline |
| 30 zones | 6 strips × 5 channels, `zone_id = strip*10 + channel` (11…65) | `gold.zone_id(x, y)`; `gold.pitch_zones` is authoritative |
| xT surface | 12 × 8 grid (8.75 m × 8.5 m cells), a **different** grid | `xt.py` `XT_GRID`; `web/lib/viz/pitch.ts` `xtCellRect` |

Pass lengths: short `< 15 m`, medium `15–30 m`, long `≥ 30 m`
(`gold.action_length`). A long **ball** is a different thing: Opta Q157
("launch"), whatever its length.

## 2. Event sets: define once, reuse everywhere

| Set | Members | Notes |
|---|---|---|
| **Shot** | `Goal`, `Attempt Saved`, `Miss`, `Post` | Use `gold.is_shot(event_type, raw_data)`. An **own goal** is a `Goal` + Q28 of its scorer's team: it counts on the opponent's score and is no shot and no goal scored for anyone (GOLD_LAYER §4.5.2). `gold.is_goal`, `gold.is_own_goal`. Keepers are still charged with it. |
| **On target** | `Goal`, or `Attempt Saved` **without Q82** | Q82 = blocked. Counting every `Attempt Saved` is the classic SoT bug. |
| **Touch** (on-ball) | `Pass, Carry, Take On, Ball touch, Clearance, Ball recovery, Keeper pick-up, Claim, Punch, Smother` + shots | Excludes Tackle / Interception / Blocked Pass / Aerial / Save: those happen while the opponent has the ball. |
| **Defensive actions** (broad) | `Tackle, Interception, Clearance, Blocked Pass, Ball recovery` | Volume metrics, `def_action_avg_x`, defensive line height. |
| **PPDA actions** (narrow) | `Tackle, Interception, Challenge`, `Foul` with `outcome='failure'`, all at `x ≥ 42` | PPDA only. Never mix with the broad set. |
| **Carry** | Synthesised, `type_id = -1`, `event_type='Carry'`, ≥ **1 m** (`MIN_CARRY_DISTANCE_M`) | Not Opta. See `opta-events-reference`. |

Opta semantics that are easy to invert (counted, not assumed; GOLD_LAYER §4.6.8):
- `Challenge` = **this player was dribbled past**. It's always `failure` and pairs
  1:1 with successful `Take On`s. That makes it `dribbled_past`, not a duel.
- `Attempted Tackle` (typeId 83) is a separate, always-failed event, and it's in
  the player `tackle_success_rate` denominator.
- `Foul`: `failure` = committed, `success` = won.
- `Aerial`: both contestants get a row, so won + lost is the true duel count.
- `Ball touch` + `success` is a **deflection**, not a touch the player chose.
- `Error` and `Good Skill` are annotations, not actions.

## 3. Player metrics (`gold.player_match_stats` → `player_season_stats`)

Source of every row: `src/gold/build_player_match_stats.sql`. Season rows sum
match rows. Ratios are STORED GENERATED columns over the summed inputs.

### Scoring
| Metric | Definition |
|---|---|
| `goals`, `goals_non_penalty` | `Goal` events; non-penalty excludes `shot_play_pattern='penalty'` |
| `shots`, `shots_on_target`, `shots_in_box` | §2 sets; in box by **shot origin** |
| `headed_shots` | Shots with `spadl_bodypart_id = 1` (`headed_goals` is only the goals) |
| `npxg_per_shot` | `npxg / (shots − penalties_taken)`. Use it over `xg_per_shot`, which counts each penalty at 0.79 |
| `xg`, `npxg` | Σ `silver.events.xg`; npxg drops penalties (fixed 0.79) |
| `xg_overperformance` | `goals_non_penalty − npxg`. Not `goals − xg`, which flatters penalty takers. |
| `big_chances` | Opta Q214 on the shot. `big_chances_missed` = the `Chance missed` event. |
| **goal thirds** (site only) | *Izquierda / Centro / Derecha*, as the shooter sees the goal; high `goal_mouth_y` is the left post, cuts at 48.4 and 51.6. Conversion = goals / shots **on target** to that third (woodwork, wide and blocked shots are not in it), no penalties (86% scored), no own goals. For a goalkeeper, saves / shots on target faced. *Primer toque* = Q328 with the foot (nearly every header carries it). League 2026/27: 39 / 17 / 40%. WEB_DATA §9.y |
| `xg_per_shot`, `shot_conversion_rate`, `shot_accuracy` | xg/shots, goals/shots, SoT/shots |

### Chance creation
| Metric | Definition |
|---|---|
| `assists` | Pass with `value_assist = '16'` (the shot it created was a Goal) |
| `key_passes` | Pass with `value_assist IN ('13','14','15')`: the shot was Miss/Post/Saved. **Excludes assists.** `chances_created = assists + key_passes`. |
| `xa` | xG of the first shot after the assist-tagged pass, in the same `sequence_id` |
| `second_assists` | Q218 |
| `crosses` / `_completed` / `_from_open_play` | Pass + Q2; open play drops Q5 (free kick) and Q6 (corner) |
| **crosses into the box** (match totals only) | *Centros al área*, completed / attempted: Pass + Q2 that ends in the box from outside it, open play only (no Q5, Q6). A cross cut out before the box is not an attempt. `src/export/db.py` `MATCH_OPEN_PLAY_SQL`; not in gold. **Not** `crosses`, which counts corners and free kicks and wherever they end |
| `through_balls` | Pass + Q4 |
| `passes_into_penalty_area` | Pass ending in the box from outside it (attempted, not completed) |
| `shot_creating_actions` | The two previous **teammate** actions before a shot, same `sequence_id`, shooter excluded |

### Passing and progression
| Metric | Definition |
|---|---|
| `passes`, `passes_completed` | `Pass`; completed = `outcome='success'` |
| **progressive** (pass and carry) | `gold.is_progressive`: end point at least **25% closer** to goal centre (105, 34) than the start. **Same rule for passes and carries.** Picked over "≥10 m upfield", which rewards sideways balls near the touchline. `progressive_passes` counts attempts, `_completed` the successful ones. **A team's figure on the site (Temporada, lab) leaves out the goalkeeper's**; gold does not (WEB_DATA §5.2). |
| `passes_into_final_third` | `x < 70 → end_x ≥ 70` |
| `passes_forward` / `_backward` | `end_x − x > 2` / `< −2` |
| `switches` | `|end_y − y| ≥ 30` |
| `long_balls` | Q157 |
| **sequence lab steps** (site only) | Opta's own tags: *Pase largo* Q1, *Centro* Q2, *Pase en profundidad* Q4, *Cambio de juego* Q196, *Pase de la muerte* Q195. **Not** the `switches`, `long_balls` or `pass_long` of this table (`md/SEQUENCE_LAB.md` §3) |
| **chipped pass** (site only) | *Pase picado*: Opta Q155. A launch (Q157) or a header (Q3) never carries it, and Opta logs no height, so a pass without it is **not** "raso". Curved on the match page's progression map |
| **match progression map** (site only) | The 30 open-play progressive passes and carries of most **VAEP** in a match (no kick-off, corner, throw-in, goal kick, free kick). Only this map: gold's `progressive_passes` still counts restarts (223 of our 246 corners pass the 25% rule) |
| **pass flow** (site only) | A completed **open-play** pass (`gold.pass_receptions`, `restart IS NULL`: no kick-off, corner, throw-in, goal kick, free kick) counted from its start zone (`gold.zone_id(pass_x, pass_y)`) to its arrival zone (`rx_zone_id`, the pass end); same-zone passes counted but not drawn. Export `flows` (WEB_DATA §7.1) |
| **pass group** (site only) | One of a player's season "types" of open-play pass: k-means on start point and 2× direction (`src/export/pass_groups.py`), top 5 by size with a mean arrow ≥ 0.75 of the members' mean length. Completion and progressive share recounted per selection. Export `maps.pass_groups` (WEB_DATA §9.x) |
| `passes_received` | Next same-team event after a completed pass (`lead()` over the team stream). `gold.pass_receptions` is the richer version (§5). |
| `xt_pass` | Σ xt of the player's passes |

### Carrying and dribbling
| Metric | Definition |
|---|---|
| `carries`, `carry_distance_total` | Synthesised carries; distance = Σ `gold.action_length` |
| `progressive_carries` | `gold.is_progressive` on a carry |
| `carries_into_final_third` / `_penalty_area` | Start outside, end inside |
| `progressive_carries_into_final_third` | Progressive **and** `x < 70 → end_x ≥ 70`. Drops the 7 m nudges over the line (median 23 m kept) |
| `receptions_final_third` / `_in_box`, `progressive_receptions` | From `gold.pass_receptions` by receiver: pass end `≥ 70` / in the box / progressive pass |
| `take_ons`, `take_ons_won` | `Take On`; won = success |
| `dispossessed` | `Dispossessed` event (lower is better) |
| `touches`, `touches_in_box`, `touches_final_third` | §2 touch set, by location |
| `xt_carry` | Σ xt of carries |

### Defending
| Metric | Definition |
|---|---|
| `tackles`, `tackles_won`, `tackles_missed` | `Tackle`, `Tackle` success, `Attempted Tackle` |
| `tackle_success_rate` | `tackles_won / (tackles + tackles_missed)`. Team grain omits `tackles_missed` and so flatters every side. |
| `dribbled_past` | `Challenge` (see §2) |
| `interceptions`, `clearances`, `blocked_passes`, `ball_recoveries` | One event type each |
| `defensive_actions` | Broad set (§2); `def_actions_final_third` at `x ≥ 70` |
| `aerials_won` / `_lost`, `aerial_win_rate` | `Aerial` by outcome |
| `ground_duels`, `ground_duel_win_rate` | *Duelos defensivos en el suelo*: won = `Tackle` (either outcome), lost = `Attempted Tackle` + `Challenge`. `tackles / (tackles + tackles_missed + dribbled_past)`. Opta has no 50/50. The won volume is `padj_tackles`. |
| `duels` | **Not a player column.** Team `duels_won` = `tackles_won + aerials_won` (WEB_DATA §14 #5). Don't treat it as independent evidence next to those two. |
| `shots_blocked` | `Save` + Q94 by an outfield player (keepers' Saves never carry Q94) |
| `aerial_duels` | `aerials_won + aerials_lost`, the floor for `aerial_win_rate` |
| `fouls_committed` / `_won`, `errors`, `offsides_provoked` | As named. `caught_offside` = `Offside Pass` (Opta has no caught-offside event). |

### Goalkeeping (NULL for outfield players)
`saves`, `goals_conceded` (**on-pitch window**, not the match score), `save_pct`,
`xg_faced`, `goals_prevented = xg_faced − goals_conceded`, claims, punches,
sweeper actions, `gk_long_ball_pct`.

### Model values
`xt` (passes + carries), `vaep`, `vaep_offensive`, `vaep_defensive`,
`vaep_actions = COUNT(vaep_value)` (never `COUNT(*)`), `vaep_per_action`.
`vaep_no_shots` and its offensive / defensive per-90s: the same without SPADL
11, 12, 13. **These are the ones the site shows for outfield players** (28 Dec
2026): with shots, a handful of goals decides the figure (GOLD_LAYER §4.6.11).

## 4. Team metrics (`gold.team_match_stats` → `team_season_stats`)

| Metric | Definition |
|---|---|
| `possession_pct` | **Clock-based**: each sequence holds the ball from its start to the next sequence start (either team) or the period end. Pass share is only the sanity check. |
| `field_tilt` | `touches_final_third / (own + opponent final-third touches)` |
| `ppda` | `opponent passes / ppda_def_actions`, both in the PPDA zone. Lower = more pressing (percentile inverted). |
| `high_turnovers` | `Ball recovery` at `x ≥ 70` |
| `defensive_line_height` | Mean `x` of broad defensive actions |
| `pass_share_{def,mid,att}_third` | Share of the team's passes by origin third |
| `counter_attack_sequences`, `high_transition_sequences` | From phase segments. **Zero league-wide means the phase pass didn't run**, not a real value. |
| Game state (`score_state`, `numbers_state`) | `gold.team_game_states`; scoreline and players **before** each event (GOLD_LAYER §4.8) |

## 5. Receptions and sequences

- **Receiver** (`gold.pass_receptions`): Opta records no receiver. The rule is
  the next same-team event by `(json_index, event_id)`, skipping opponent and
  administrative rows. The reception point is the pass end (`rx_x, rx_y,
  rx_zone_id`). `rx_gap_m` lets you drop the 1.9% where the first action is
  > 5 m away. `spell_end` says what the receiver did next (pass_completed,
  pass_failed, miscontrol, shot, foul_won, take_on_failed, dispossessed,
  other). Flags available: `is_progressive`, `is_cross`, `is_through_ball`,
  `is_long_ball`, `rx_in_box`.
- **Progressive reception** = a row of `gold.pass_receptions` with
  `is_progressive`. No separate column is needed.
- **Sequence** = one team's possession (`sequences.py` classifier). Rules and
  traps are in the `phases-of-play` skill and `md/GOLD_SEQUENCES.md`.
  `sequence_number` is per **team**. `sequence_id` renumbers on every rebuild,
  so quote kick-off time instead. Style analysis filters `event_count ≥ 3`.
- **Play (jugada)** = one or more consecutive sequences of a team that the
  opponent never took the ball off (a rebound, a second ball after a short
  clearance). The opponent "had the ball" if it attempted a pass, carry,
  take-on or shot, was dispossessed, its keeper held it, there was a drop
  ball, or its clearance landed in our half. `gold.plays`;
  `gold.sequences.play_id`. Spec: `md/GOLD_PLAYS.md` §2.
- **Tipo de jugada** = one label per play from a decision tree (how it
  started, then what it did): Penalti, Falta directa, Córner, Falta al área,
  Saque de banda al área, Contraataque, Robo alto, Juego directo, Ataque
  directo (reaches the final third with ≤ 5 passes), Ataque posicional (≥ 6
  passes), Sin llegada. `gold.plays.play_type`; `GOLD_PLAYS.md` §3. **Not** a
  phase of play: the **fases del juego** are segments, several per sequence
  (`phases-of-play`). Never label one with the other's words.
- **Segunda jugada** = a sequence that continues an earlier sequence of its
  play (`gold.sequences.is_second_play`); per play `second_play_shot_count`,
  `second_play_xg`. About 32% of league xG (2025/26).
- **Corners** (lab blocks 4.3, 4.6, 4.7; DATA_LAB §4.4, agreed 16 Dec 2026).
  A corner is a pass with Q6. **Side** is the taking team's view: from the
  left = start `y > 34` (low y is the right flank). **Swing**: Q223
  in-swinger = *cerrado*, Q224 out-swinger = *abierto*; Q225 (straight, 10
  in 2025/26) counts as untagged. 2025/26: 96.5% of deliveries ending in the
  box carry Q223 / Q224 (2,723 / 2,822); short corners almost never do (80 /
  850), so a short corner is its own row, not a swing. **Delivery zone**: the
  pass end in the corner's near frame (`u` = metres across from the taker's
  touchline, `d` = metres from the goal line), ten zones on the box markings:
  *en corto* (`u` < 13.84), *lado lejano fuera* (`u` > 54.16), *rechace*
  (outside the box, `d` > 16.5), the two box sides (13.84–24.84,
  43.16–54.16), *frontal* (`d` 11–16.5), and the six-yard box and the strip
  to the penalty spot each split at the centre into *primer* / *segundo palo*
  (near / far relative to the taker). **xG per corner** = Σ `gold.plays.xg`
  of the corner plays / corners: the whole play until the opponent has the
  ball, its segunda jugada included. Shots and goals the same way. The
  delivery curves on the site are drawn from start, end and swing, not
  tracked. **Habits** (block 4.3, DATA_LAB §9.9): shares of all the club's
  corners, short included: *en corto*, *cerrados*, *abiertos*, *al área
  pequeña* (labelled against La Liga, own corners only); *al primer palo*
  (near half of the goal area, out to the penalty spot), *desde la
  izquierda*, *acaban en tiro* (no label). Habits, never good or bad.
- **xG of a play**: totals use Σ xG (`gold.plays.xg`, reconciles with team
  xG); the value of ONE play is 1 − Π(1 − xG) (`gold.plays.xg_play`), since a
  rebound exists only because the first shot missed. "Plays ending in a shot"
  is not the same count as "shots".

- **Lab metrics** (`src/export/lab_totals.py`; settled 23 Dec 2026, DATA_LAB
  §9.1). *Entry* = first completed open-play pass or carry over x = 70 (or into
  the box); not gold's `final_third_entries`. *Loss* = open-play possession of
  3+ actions ending in `turnover`; *time to regain* = to our next possession of
  the same half. *Direct speed* = metres gained per second in open-play
  possessions (3+ actions) that gain 20 m or more. *xP* = exact scoreline from
  each shot's xG. *Salida rival cortada* = rival build-up that never leaves its
  own third. *Nunca se asienta* = open-play possession of 3+ actions with fewer than 3
  passes or carries in its first visit to each third (§9.8). *Valor en el último tercio* = VAEP of
  passes, crosses, carries and take-ons starting at x ≥ 70, shots out.
  *Zona* ("Nivel Europa", "Media tabla"…) = distance to the league's mean,
  adjusted for matches and reliability, **not** a place in the table; "Muy
  variable" = mostly luck, no zone (`web/lib/lab/zones.ts`, DATA_LAB §9.7). A
  new lab metric needs `npm run lab:reliability -- 1000 --write`.

## 6. Model values

| Model | One line | Detail |
|---|---|---|
| **xG** | XGBoost on StatsBomb open data (~82k shots). Open-play model Platt-calibrated, free-kick model raw. Penalties fixed at **0.79**. Own goals never scored. | `src/silver/events/xg.py` |
| **xT** (the match page's surface is open play only; its "xT generado" total and momentum count everything) | `end_zone − start_zone` on a fixed 12×8 grid, passes and carries only. **A failed action earns 0** (since 16 Sep 2026). | `src/silver/events/xt.py` |
| **VAEP** | Retrained, calibrated scores/concedes classifiers; `vaep = offensive + defensive`. Set on SPADL-mappable actions only. | `vaep-model` skill. Keepers inflate per-90 VAEP; leaders exclude GK. |
| **Peak danger** (`peak_p_score`, export `danger`, "Peligro") | The highest P(score) a chain or play reached before a shot, 0-1. Ranks plays; replaced the summed VAEP, which only says how the play ended. NULL when it was only a shot. | `src/gold/sequence_danger.py`, GOLD_LAYER §4.1.5 |
| **VAEP by tipo de jugada** | VAEP per match of the plays of a type, shots left out. Beside it, per 100 plays against the league mean of that same type, without a zone. | Lab block 0.8, DATA_LAB §9.10 |
| **Value of defending** | VAEP per 100 clearances, tackles or interceptions and blocks; per action, so defending more is not defending better. | Lab block 2.7, DATA_LAB §9.10 |
| **Errors that end in a shot or goal** | `Error` events Opta marks with Q169 (shot) or Q170 (goal), by the club that errs. A count, never a zone (split-half 0.24). | Lab block 2.5, DATA_LAB §9.10 |
| **VAEP in open play** (match totals) | *VAEP en juego abierto*: Σ `vaep_value` of passes, crosses, carries and take-ons (SPADL 0, 1, 7, 21, the lab's "play" set) that are not a restart. No shots, no defending. What follows a corner counts. Mean 1.30 per team-match, never negative in our 55. `src/export/db.py` `MATCH_OPEN_PLAY_SQL` | WEB_DATA §7.2 |
| **Danger against La Liga** (player page) | *Más peligro que el X %*: percent rank of `peak_p_score` among every La Liga possession of 3+ actions of that season. *Muy peligrosa* = in the top 10% (6.8% peak danger or more in 2026/27). Forwards nearly always beat centre-backs: compare within a position. `src/export/db.py` `DANGER_RANK_SQL` | WEB_DATA §9.y |
| **Cost of a loss** | Minus the VAEP of a failed open-play pass, cross, take-on or touch: chance given up (offensive part) + danger opened (defensive part). Excludes `Dispossessed` (no SPADL type). Shown per 100 losses. **A higher cost is not worse**: it goes with winning (+0.89 with points in 2025/26), because losses near the rival's box cut more. Only danger opened reads as good or bad (DATA_LAB §9.9). | `src/export/vaep.py`, WEB_DATA §10b |

## 7. Normalisation and percentiles

- **Per-90** = `SUM(metric) * 90 / SUM(minutes)`. It's a generated column, so
  averaging per-match rates can't even be expressed. Ratios get **no** per-90.
- **Possession-adjusted (`padj_*`)** = `metric * 50 / opponent_possession_pct`,
  adjusted **per match and then summed**. It exists for tackles, interceptions,
  clearances, recoveries, blocked passes and defensive actions. Rank defenders
  on `padj_*`, never on raw volume.
- **Position group** comes from the Opta **formation slot** through
  `gold.formation_slot_positions`: `GK, CB, RB, LB, MID, W, ST`. Not from
  `match_lineups.position` (substitutes are `SUB`), and not from
  `players.position_raw`. A season's primary group is the minutes-weighted one.
- **Role** (`player_season_stats.role_group`) is the percentile peer key: the
  primary group, except a `MID` with **≥ 30% of touches in the final third**
  is `AM` (GOLD_LAYER §4.6.2a). 27 AMs / 70 MIDs in 2025/26. The slot alone
  can't see it: a 4-3-3's advanced 8 is a CM.
- **Which metrics are ranked for which role** lives in the seed of
  `gold.percentile_metrics` (`sql/ddl/gold_players.sql`, 61 metrics), and the
  seed **is** the screen-03 spine (README-PLAYER §4; layout in
  `src/export/config.py` `PLAYER_SPINE`). Lower is better for dispossessed,
  dribbled_past, fouls_committed, errors and goals_conceded. Rates carry an
  attempt floor (`attempts_column`, `min_attempts`: 10, 20 for pass %).
  A typo in a metric name yields NULL, not an error (gate G12).
- **Nivel** of a player's figure (site only, 1 Jan 2027): *Élite, Alto, En la
  media, Bajo, Muy bajo* = distance to the mean of the role's peers in standard
  deviations, pulled to the mean by few minutes and low reliability, cuts at 0.5
  and 1.25 (`web/lib/player/level.ts`). Not a place. The percentile is only in
  the metric's definition.
- **Two eligibility gates. Know which one you're showing:**
  - gold `player_season_percentiles`: a flat **450 min**, empty for roughly
    the first 13 matchdays.
  - site export: **25% of the club's available minutes**
    (`MIN_MINUTES_SHARE` in `src/export/config.py`). The site's numbers are
    the export's.
  - RB and LB are pooled into `FB`, and AM into `MID`, only when the role has
    fewer than 20 eligible players. Always ship `peer_n`.

## 8. What Opta does not give us, and known brief conflicts

**Not in the data. Never promise these:**
- **Pressures / pressing events** (StatsBomb has them; Opta doesn't). Nearest
  honest proxies: `ppda` (team), `padj_ball_recoveries_per_90`,
  `def_actions_final_third`, `high_turnovers`.
- **Pass receiver.** Derived (§5).
- **Position changes in a match.** typeId 35 is absent. The slot is the
  starting one, and formation changes aren't reflected.
- **Caught offside** as its own event (use `Offside Pass`).
- **Off-ball runs, tracking data, defensive line from tracking.**

**`README-PLAYER.md` (screen 03) vs the repo.** The brief was rewritten as v2 on
10 Oct 2026 with the resolutions below. The percentile spine (open decision 4)
was settled with the user on 15 Oct 2026 (per-role cards, README-PLAYER §4),
and the KPI sets (decision 2) on 16 Oct 2026 (per role, VAEP as the model
value); the other four it marks **(proposed)** still need the user's OK. The table
records what the original mock said.

| Brief says | Repo has | Suggested resolution |
|---|---|---|
| Progressive pass "≥10 m upfield, ends in opp. half" | `gold.is_progressive` (25% closer to goal) | Keep the repo rule and change the legend copy |
| Carry "≥5 m under control" | Carries ≥ 1 m; progressive carries use the 25% rule | Settled 30 Dec 2026: the map shows every carry from 5 m, filtered at 5 / 10 / 20 m, progressive in blue |
| Touch heat on a 12×8 grid | Player heatmap uses the 30 zones (WEB_DATA §9); 12×8 is the xT grid | 30 zones (`ZoneHeatmap`) |
| Defending percentile: **Pressures** | Not in Opta | Swap for `padj_ball_recoveries_per_90` or `def_actions_final_third` |
| Duels / 50/50 duels | No 50/50 event | `ground_duel_win_rate` (§3 Defending) |
| Percentile groups "Forwards / Midfielders / Defenders", 900' floor | Roles `GK CB RB LB MID AM W ST`, 25% export gate | Use the repo roles; heading names the peer group |
| Tables `gold.player_events`, `player_touch_grid`, `player_season_metrics`, `player_profile` | Don't exist. The site reads `players/{id}.json` from `src/export` | Extend the export contract (WEB_DATA §9), not gold |
| Bio: age, born, height, weight, foot, nationality, contract, photo | `silver.players` has `date_of_birth` and `height_cm` (both hand-filled, may be NULL), `nationality`, `preferred_foot` (derived). No weight, contract or photo. | Ship what exists. Weight, contract and photo are hand-authored content or omitted. |

## 9. Adding a metric

1. Define it here in one line **first**, using the §2 sets and the §1 helpers.
   If it needs a new geometric rule, add a function to `gold_functions.sql`;
   don't inline a CASE.
2. Count it at **match grain** in `build_*_match_stats.sql`, add the column to
   both match and season DDL (`ALTER … ADD COLUMN IF NOT EXISTS`), and make
   ratios and per-90s generated columns.
3. To rank it, add a `gold.percentile_metrics` row with its groups and direction.
4. To show it, add the key to `src/export/config.py` and the Spanish label to
   `web/lib/labels.ts`.
5. Rebuild gold, run the GOLD_LAYER §9.5 gates, and record a measured value in
   GOLD_LAYER §4.6.
