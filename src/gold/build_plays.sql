-- ═══════════════════════════════════════════════════════════════════════════
-- build_plays.sql — gold.plays + gold.sequences.play_id / play_chain_number
-- ═══════════════════════════════════════════════════════════════════════════
--
-- Spec: md/GOLD_PLAYS.md (the link rule §2, the tree §3, the values §4).
--
-- Runs as:  python -m src.gold.build_gold --step plays
--
-- Parameter
--   %(match_ids)s :: int[]   NULL = every match (full rebuild, the default).
--
-- Reads gold.sequences, including the phase flags written by the
-- sequence_phases step (has_set_piece, has_counter_attack,
-- has_high_transition), so it runs after that step.
--
-- Three statements:
--   1. reset the scope (plays deleted, play columns nulled);
--   2. link the sequences into plays and number them (UPDATE gold.sequences);
--   3. one gold.plays row per play, with its tipo de jugada;
-- then a DO block checks the invariants and aborts the step if one fails.
-- Its RAISE placeholders are written %% because this file goes through
-- psycopg2 with parameters, which turns %% back into a single one.
--
-- Ordering is (json_index, event_id) of each chain's first event, never
-- sequence_number, which is per team (GOLD_LAYER §9.5 gate G10).
-- ═══════════════════════════════════════════════════════════════════════════

-- Same planner guard as build_sequences.sql: the events x sequences joins
-- below are estimated far too small and go quadratic in nested loops.
SET LOCAL enable_nestloop = off;


-- ── 1. reset ──────────────────────────────────────────────────────────────
DELETE FROM gold.plays
WHERE %(match_ids)s::int[] IS NULL
   OR match_id = ANY (%(match_ids)s::int[]);

UPDATE gold.sequences
SET play_id = NULL, play_chain_number = NULL
WHERE (%(match_ids)s::int[] IS NULL OR match_id = ANY (%(match_ids)s::int[]))
  AND play_id IS NOT NULL;


-- ── 2. link sequences into plays (GOLD_PLAYS.md §2) ──────────────────────
--
-- A sequence CONTINUES the previous play of its team when it is open play and
--   (a) the chain just before it, in the match, is the same team's, at most
--       10 s earlier (a keeper save or a deflection is not a chain of its
--       own, so a rebound often looks like this); or
--   (b) the chain just before it is the opponent's, the opponent never HAD
--       THE BALL in it, and the chain before that is ours, at most 10 s
--       earlier.
-- The opponent had the ball when its chain holds any attempted pass, carry,
-- take-on, shot, dispossession or keeper hold; a drop ball also ends the play,
-- and so does a clearance that lands in OUR half (halfway line, the set-piece
-- rule of phases-of-play §2.3). Anything else in between (a block, an
-- interception, an aerial, a deflection, a short clearance) does not.
-- An own goal ('Goal' of the chain's own team) ends the play like any goal.
WITH params AS (
    SELECT 10      AS max_gap_s,        -- seconds between our two chains
           52.5::real AS halfway_x      -- a clearance landing short of it ends the play
),
seq AS (
    SELECT s.sequence_id, s.match_id, s.team_id, s.period, s.sequence_type,
           s.start_event_id, se.json_index AS start_ji,
           s.start_minute * 60 + s.start_second AS t0,
           s.end_minute   * 60 + s.end_second   AS t1
    FROM gold.sequences s
    JOIN silver.events se ON se.event_id = s.start_event_id
    WHERE %(match_ids)s::int[] IS NULL OR s.match_id = ANY (%(match_ids)s::int[])
),
-- Does this chain end a play of the OTHER team? Read from its own events.
breaks AS (
    SELECT s.sequence_id,
           bool_or(
               (e.team_id = s.team_id
                AND e.event_type IN ('Pass','Offside Pass','Carry','Take On',
                                     'Dispossessed','Goal','Attempt Saved',
                                     'Miss','Post','Keeper pick-up','Claim'))
            OR e.event_type = 'Referee Drop Ball'
            -- a clearance is in the clearing team's frame: it lands in the
            -- attacking team's half when 105 - end_x < halfway, i.e. end_x > halfway
            -- (every clearance carries end_x today; a missing one counts as short)
            OR (e.team_id = s.team_id AND e.event_type = 'Clearance'
                AND COALESCE(e.end_x > p.halfway_x, FALSE))
           ) AS ends_play
    FROM seq s
    JOIN silver.events e ON e.sequence_id = s.sequence_id
    CROSS JOIN params p
    GROUP BY s.sequence_id
),
lagged AS (
    SELECT q.*,
           lag(q.team_id, 1)  OVER w AS p1_team,
           lag(q.t1, 1)       OVER w AS p1_t1,
           lag(b.ends_play, 1) OVER w AS p1_ends_play,
           lag(q.team_id, 2)  OVER w AS p2_team,
           lag(q.t1, 2)       OVER w AS p2_t1
    FROM seq q
    LEFT JOIN breaks b USING (sequence_id)
    WINDOW w AS (PARTITION BY q.match_id, q.period ORDER BY q.start_ji, q.start_event_id)
),
linked AS (
    SELECT l.*,
           COALESCE(l.sequence_type = 'open_play' AND (
               (l.p1_team = l.team_id AND l.t0 - l.p1_t1 <= p.max_gap_s)
            OR (l.p1_team <> l.team_id
                AND NOT COALESCE(l.p1_ends_play, TRUE)
                AND l.p2_team = l.team_id
                AND l.t0 - l.p2_t1 <= p.max_gap_s)
           ), FALSE) AS continues
    FROM lagged l CROSS JOIN params p
),
numbered AS (
    SELECT l.*,
           sum(CASE WHEN l.continues THEN 0 ELSE 1 END)
               OVER (PARTITION BY l.match_id, l.team_id
                     ORDER BY l.start_ji, l.start_event_id) AS play_no
    FROM linked l
),
assigned AS (
    SELECT n.sequence_id,
           first_value(n.sequence_id) OVER p AS play_id,
           row_number()               OVER p AS play_chain_number
    FROM numbered n
    WINDOW p AS (PARTITION BY n.match_id, n.team_id, n.play_no
                 ORDER BY n.start_ji, n.start_event_id)
)
UPDATE gold.sequences s
SET play_id = a.play_id,
    play_chain_number = a.play_chain_number
FROM assigned a
WHERE a.sequence_id = s.sequence_id;


-- ── 3. one row per play, with its tipo de jugada (GOLD_PLAYS.md §3, §4) ──
INSERT INTO gold.plays (
    play_id, last_sequence_id,
    match_id, team_id, opponent_team_id, competition_season_id, match_date, is_home,
    period, start_minute, start_second, end_minute, end_second, duration_seconds,
    sequence_type, start_trigger, start_x, early_direct_long,
    chain_count, event_count, pass_count, max_x,
    play_type,
    outcome, shot_count, goal_count, xg, xg_play, xt, vaep,
    second_play_chain_count, second_play_shot_count, second_play_xg
)
WITH members AS (
    SELECT s.*
    FROM gold.sequences s
    WHERE s.play_id IS NOT NULL
      AND (%(match_ids)s::int[] IS NULL OR s.match_id = ANY (%(match_ids)s::int[]))
),
agg AS (
    SELECT play_id,
           count(*)::smallint                                         AS chain_count,
           sum(event_count)::smallint                                 AS event_count,
           sum(pass_count)::smallint                                  AS pass_count,
           max(max_x)                                                 AS max_x,
           sum(xt)                                                    AS xt,
           sum(vaep)                                                  AS vaep,
           (count(*) FILTER (WHERE play_chain_number > 1))::smallint  AS second_play_chain_count
    FROM members
    GROUP BY play_id
),
last_chain AS (
    SELECT DISTINCT ON (play_id)
           play_id, sequence_id, outcome, end_minute, end_second
    FROM members
    ORDER BY play_id, play_chain_number DESC
),
-- Shots read from silver, one row per shot, so the play's chance of scoring
-- can be formed from the individual xG values (§4).
shots AS (
    SELECT m.play_id,
           count(*)::smallint                                       AS shot_count,
           (count(*) FILTER (WHERE gold.is_goal(e.event_type, e.raw_data)))::smallint AS goal_count,
           sum(COALESCE(e.xg, 0))                                   AS xg,
           -- 1 − Π(1 − xG); the cap keeps ln() finite on an xG of 1
           1 - exp(sum(ln(1 - least(COALESCE(e.xg, 0), 0.9999))))  AS xg_play,
           (count(*) FILTER (WHERE m.play_chain_number > 1))::smallint AS sp_shots,
           COALESCE(sum(e.xg) FILTER (WHERE m.play_chain_number > 1), 0) AS sp_xg
    FROM members m
    JOIN silver.events e
      ON e.sequence_id = m.sequence_id AND e.team_id = m.team_id
    WHERE gold.is_shot(e.event_type, e.raw_data)
    GROUP BY m.play_id
),
-- The first chain's first three own events: a direct free kick (the first
-- event is the shot) and an early long ball (the test of
-- src/gold/sequence_phases.py has_direct_long, windowed as WEB_DATA §7.6).
root_events AS (
    SELECT e.sequence_id, e.event_type, e.x, e.y, e.end_x, e.end_y,
           gold.is_shot(e.event_type, e.raw_data) AS is_shot,
           row_number() OVER (PARTITION BY e.sequence_id
                              ORDER BY e.json_index, e.event_id) AS rn
    FROM members r
    JOIN silver.events e
      ON e.sequence_id = r.sequence_id AND e.team_id = r.team_id
    WHERE r.play_chain_number = 1
),
root_flags AS (
    SELECT sequence_id,
           bool_or(rn = 1 AND is_shot) AS first_is_shot,
           bool_or(event_type IN ('Pass','Carry')
                   AND end_x - x >= 32
                   AND abs(end_y - y) <= tan(radians(30)) * (end_x - x))     AS early_long
    FROM root_events
    WHERE rn <= 3
    GROUP BY sequence_id
),
assembled AS (
    SELECT r.*,
           a.chain_count, a.event_count AS p_event_count, a.pass_count AS p_pass_count,
           a.max_x AS p_max_x, a.xt AS p_xt, a.vaep AS p_vaep, a.second_play_chain_count,
           l.sequence_id AS last_sequence_id, l.outcome AS last_outcome,
           l.end_minute AS p_end_minute, l.end_second AS p_end_second,
           (l.end_minute * 60 + l.end_second)
             - (r.start_minute * 60 + r.start_second)                AS p_duration,
           COALESCE(f.first_is_shot, FALSE)                          AS first_is_shot,
           COALESCE(f.early_long, FALSE)                             AS early_long,
           sh.shot_count AS p_shot_count, sh.goal_count AS p_goal_count,
           sh.xg AS p_xg, sh.xg_play AS p_xg_play, sh.sp_shots, sh.sp_xg
    FROM members r
    JOIN agg a        USING (play_id)
    JOIN last_chain l USING (play_id)
    LEFT JOIN shots sh USING (play_id)
    LEFT JOIN root_flags f ON f.sequence_id = r.sequence_id
    WHERE r.play_chain_number = 1
)
SELECT
    x.play_id, x.last_sequence_id,
    x.match_id, x.team_id, x.opponent_team_id, x.competition_season_id, x.match_date, x.is_home,
    x.period, x.start_minute, x.start_second, x.p_end_minute, x.p_end_second,
    GREATEST(x.p_duration, 0),
    x.sequence_type, x.start_trigger, x.start_x, x.early_long,
    x.chain_count, x.p_event_count, x.p_pass_count, x.p_max_x,
    -- The tree (GOLD_PLAYS.md §3). First match wins: how the play STARTED
    -- (restart, then regain), then what it DID (long ball, then reaching the
    -- final third with few or many passes).
    CASE
        WHEN x.sequence_type = 'penalty'                           THEN 'penalty'
        WHEN x.sequence_type = 'free_kick' AND x.first_is_shot     THEN 'direct_free_kick'
        WHEN x.sequence_type = 'corner'                            THEN 'corner'
        WHEN x.has_set_piece AND x.sequence_type = 'free_kick'     THEN 'free_kick'
        WHEN x.has_set_piece AND x.sequence_type = 'throw_in'      THEN 'throw_in'
        WHEN x.has_counter_attack                                  THEN 'counter_attack'
        WHEN x.has_high_transition                                 THEN 'high_regain'
        -- a regain already in the final third cannot gain the 16.5 m that
        -- has_high_transition asks for; it keeps the tempo test
        WHEN x.start_trigger IN ('tackle','interception','recovery','block')
             AND gold.third(x.start_x) = 3
             AND (x.p_duration <= 20 OR x.p_pass_count <= 8)       THEN 'high_regain'
        WHEN x.early_long                                          THEN 'direct_long'
        WHEN gold.third(x.p_max_x) = 3 AND x.p_pass_count <= 5     THEN 'direct_attack'
        WHEN gold.third(x.p_max_x) = 3                             THEN 'positional'
        ELSE                                                            'no_arrival'
    END,
    x.last_outcome,
    COALESCE(x.p_shot_count, 0), COALESCE(x.p_goal_count, 0),
    COALESCE(x.p_xg, 0), COALESCE(x.p_xg_play, 0), x.p_xt, x.p_vaep,
    x.second_play_chain_count, COALESCE(x.sp_shots, 0), COALESCE(x.sp_xg, 0)
FROM assembled x;


-- ── 4. invariants: abort the step rather than publish a wrong grouping ───
DO $$
DECLARE
    v_unassigned BIGINT;
    v_orphans    BIGINT;
    v_plays      BIGINT;
    v_roots      BIGINT;
    v_shots_seq  BIGINT;
    v_shots_play BIGINT;
    v_xg_seq     DOUBLE PRECISION;
    v_xg_play    DOUBLE PRECISION;
BEGIN
    SELECT count(*) INTO v_unassigned FROM gold.sequences WHERE play_id IS NULL;
    IF v_unassigned > 0 THEN
        RAISE EXCEPTION 'plays: %% sequences have no play_id', v_unassigned;
    END IF;

    SELECT count(*) INTO v_orphans
    FROM gold.sequences s LEFT JOIN gold.plays p USING (play_id)
    WHERE p.play_id IS NULL;
    IF v_orphans > 0 THEN
        RAISE EXCEPTION 'plays: %% sequences point at a play that was not written', v_orphans;
    END IF;

    SELECT count(*) INTO v_plays FROM gold.plays;
    SELECT count(*) INTO v_roots FROM gold.sequences WHERE play_chain_number = 1;
    IF v_plays <> v_roots THEN
        RAISE EXCEPTION 'plays: %% plays but %% first chains', v_plays, v_roots;
    END IF;

    -- every shot of a sequence lands in exactly one play
    SELECT sum(shot_count) INTO v_shots_seq  FROM gold.sequences;
    SELECT sum(shot_count) INTO v_shots_play FROM gold.plays;
    IF v_shots_seq IS DISTINCT FROM v_shots_play THEN
        RAISE EXCEPTION 'plays: shots do not reconcile (sequences %%, plays %%)',
                        v_shots_seq, v_shots_play;
    END IF;

    SELECT sum(COALESCE(xg, 0)) INTO v_xg_seq  FROM gold.sequences;
    SELECT sum(xg)              INTO v_xg_play FROM gold.plays;
    IF abs(v_xg_seq - v_xg_play) > 0.5 THEN
        RAISE EXCEPTION 'plays: xG does not reconcile (sequences %%, plays %%)',
                        v_xg_seq, v_xg_play;
    END IF;
END $$;
