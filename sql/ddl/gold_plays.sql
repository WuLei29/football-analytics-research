-- ═══════════════════════════════════════════════════════════════════════════
-- gold_plays.sql — DDL for plays ("jugadas") and the tipo de jugada
-- ═══════════════════════════════════════════════════════════════════════════
--
-- Spec: md/GOLD_PLAYS.md
--
-- A PLAY is one or more consecutive sequences of the same team that the
-- opponent never took the ball off: a rebound after a save, a second ball
-- after a short clearance. The sequences stay exactly as sequences.py cut them
-- (nothing here re-segments a possession); a play only groups them.
--
-- Creates:
--   gold.plays                          one row per play, with its tipo de jugada
--   gold.sequences.play_id              the play each sequence belongs to
--   gold.sequences.play_chain_number    1 = the chain that opened the play
--   gold.sequences.is_second_play       the "segunda jugada" flag (chain > 1)
--
-- Written by src/gold/build_plays.sql (step `plays`, after `sequence_phases`).
--
-- play_id IS the sequence_id of the play's first chain. gold.plays points back
-- to that chain ON DELETE CASCADE, so rebuilding gold.sequences removes the
-- plays with it and can never leave a play pointing at a sequence that is
-- gone. gold.sequences.play_id carries no FK in the other direction (that
-- would make the two tables a delete cycle); the build checks it instead.
--
-- Idempotent: safe to run repeatedly. Drops nothing.
-- Run once:  psql "$FOOTBALL_DB_DSN" -f sql/ddl/gold_plays.sql
-- ═══════════════════════════════════════════════════════════════════════════

CREATE TABLE IF NOT EXISTS gold.plays (
    -- ── grain ──────────────────────────────────────────────────────────────
    play_id                 VARCHAR(24) PRIMARY KEY
                                REFERENCES gold.sequences(sequence_id) ON DELETE CASCADE,
    last_sequence_id        VARCHAR(24) NOT NULL,

    -- ── context (denormalised, as on gold.sequences) ───────────────────────
    match_id                INT      NOT NULL REFERENCES silver.matches(match_id),
    team_id                 INT      NOT NULL REFERENCES silver.teams(team_id),
    opponent_team_id        INT      NOT NULL REFERENCES silver.teams(team_id),
    competition_season_id   INT      NOT NULL
                                     REFERENCES silver.competition_seasons(competition_season_id),
    match_date              DATE     NOT NULL,
    is_home                 BOOLEAN  NOT NULL,
    period                  SMALLINT NOT NULL,
    start_minute            SMALLINT NOT NULL,
    start_second            SMALLINT NOT NULL,
    end_minute              SMALLINT NOT NULL,
    end_second              SMALLINT NOT NULL,
    -- first chain's start to last chain's end, from minute*60+second
    duration_seconds        REAL     NOT NULL,

    -- ── how it started: the first chain's own values ──────────────────────
    sequence_type           VARCHAR(12) NOT NULL,
    start_trigger           VARCHAR(14) NOT NULL,
    start_x                 REAL,
    -- a ball >= 32 m forward within 30 deg of the goal axis among the first
    -- chain's first three own events (WEB_DATA §7.6, 22 Sep 2026)
    early_direct_long       BOOLEAN  NOT NULL,

    -- ── what it did: summed / maxed over its chains ───────────────────────
    chain_count             SMALLINT NOT NULL,
    event_count             SMALLINT NOT NULL,   -- possessing team only, as on sequences
    pass_count              SMALLINT NOT NULL,   -- attempted passes, no carries
    max_x                   REAL,

    -- ── the label: one per play, the decision tree of GOLD_PLAYS.md §3 ────
    play_type               VARCHAR(18) NOT NULL
        CONSTRAINT plays_play_type_check
        CHECK (play_type IN ('penalty','direct_free_kick','corner','free_kick',
                             'throw_in','counter_attack','high_regain',
                             'direct_long','direct_attack','positional',
                             'no_arrival')),

    -- ── how it ended ──────────────────────────────────────────────────────
    outcome                 VARCHAR(18) NOT NULL,   -- the last chain's outcome
    shot_count              SMALLINT NOT NULL DEFAULT 0,
    goal_count              SMALLINT NOT NULL DEFAULT 0,
    -- Σ shot xG: additive, reconciles with team xG. Use for totals.
    xg                      REAL     NOT NULL DEFAULT 0,
    -- 1 − Π(1 − shot xG): the chance the play scored at least once. A rebound
    -- exists only because the first shot missed, so the sum overstates a
    -- multi-shot play. Use to value or rank ONE play, never to total.
    xg_play                 REAL     NOT NULL DEFAULT 0,
    xt                      REAL,
    vaep                    REAL,

    -- ── the segunda jugada: everything after the first chain ──────────────
    second_play_chain_count SMALLINT NOT NULL DEFAULT 0,
    second_play_shot_count  SMALLINT NOT NULL DEFAULT 0,
    second_play_xg          REAL     NOT NULL DEFAULT 0,

    CHECK (chain_count >= 1),
    CHECK (second_play_chain_count = chain_count - 1),
    CHECK (xg_play <= xg + 1e-4)
);

CREATE INDEX IF NOT EXISTS plays_match_team_idx
    ON gold.plays (match_id, team_id);
CREATE INDEX IF NOT EXISTS plays_season_team_type_idx
    ON gold.plays (competition_season_id, team_id, play_type);
CREATE INDEX IF NOT EXISTS plays_xg_play_idx
    ON gold.plays (team_id, xg_play DESC);


-- Peak danger, 28 Dec 2026 (GOLD_LAYER §4.1.5): the max over the play's chains.
ALTER TABLE gold.plays
    ADD COLUMN IF NOT EXISTS peak_p_score REAL;


ALTER TABLE gold.sequences
    ADD COLUMN IF NOT EXISTS play_id           VARCHAR(24),
    ADD COLUMN IF NOT EXISTS play_chain_number SMALLINT,
    ADD COLUMN IF NOT EXISTS is_second_play    BOOLEAN
        GENERATED ALWAYS AS (play_chain_number > 1) STORED;

CREATE INDEX IF NOT EXISTS sequences_play_idx
    ON gold.sequences (play_id);
