-- Example DDL for pg-cdc-triggers.
--
-- SHAPE (do not change):
--   - cdc_events column set and operation_type CHECK constraint
--   - tracked_tables column set, including the change_capture_threshold placeholder
--   - tracked_tables_schema_history diff-optimized shape (columns_json + captured_at + capture_source)
--   - the uniqueness constraint on (source_schema, source_table) in tracked_tables
--
-- PARAMETERS (change for your environment):
--   - schema (here: cdc) where the pattern's own tables live
--   - whether cdc_events is partitioned (see Decision 1 in PATTERN.md)
--   - sink naming

-- ===================================================================
-- Step 1: Schema for the pattern's own tables.
-- ===================================================================

CREATE SCHEMA IF NOT EXISTS cdc;

-- ===================================================================
-- Step 2: Sequence that supplies event_id.
--
-- SHAPE: one sequence feeds the sink's event_id column. This gives
-- practical uniqueness of event_id while the PK (compound with
-- created_at if partitioned) only enforces tuple uniqueness.
-- Same invariant as pg-partition-unique-pk INV-01.
-- ===================================================================

CREATE SEQUENCE IF NOT EXISTS cdc.cdc_events_id_seq;

-- ===================================================================
-- Step 3: The sink table.
--
-- This example shows the NON-partitioned shape for clarity. For the
-- partitioned shape (recommended for production), apply the
-- pg-partition-unique-pk pattern to this table after creation:
--   - Change the DDL to PARTITION BY RANGE (created_at)
--   - Change the PK to (event_id, created_at)
--   - Create initial partitions covering your backfill window
-- ===================================================================

CREATE TABLE IF NOT EXISTS cdc.cdc_events (
    event_id         BIGINT NOT NULL DEFAULT nextval('cdc.cdc_events_id_seq'),
    source_schema    TEXT NOT NULL,
    source_table     TEXT NOT NULL,

    -- SHAPE: single-character enum. I/U/D for live events; B for baseline.
    -- See PATTERN.md INV-03 for the semantic distinction between I and B.
    operation_type   CHAR(1) NOT NULL CHECK (operation_type IN ('I', 'U', 'D', 'B')),

    -- Primary-key values of the affected source row, as a JSONB object.
    -- E.g., for a source with PK (customer_id, event_id):
    --   {"customer_id": 42, "event_id": 100}
    pk_values        JSONB NOT NULL,

    -- The row payload.
    --   I: {"old_row": null, "new_row": {...}}
    --   U: {"old_row": {...}, "new_row": {...}}
    --   D: {"old_row": {...}, "new_row": null}
    --   B: {"old_row": null, "new_row": {...}}  -- pre-state NOT known-nonexistent
    change_data      JSONB NOT NULL,

    created_at       TIMESTAMPTZ NOT NULL DEFAULT now(),

    PRIMARY KEY (event_id)
);

ALTER SEQUENCE cdc.cdc_events_id_seq OWNED BY cdc.cdc_events.event_id;

CREATE INDEX IF NOT EXISTS cdc_events_source_idx
    ON cdc.cdc_events (source_schema, source_table, created_at);

CREATE INDEX IF NOT EXISTS cdc_events_created_idx
    ON cdc.cdc_events (created_at);

COMMENT ON TABLE cdc.cdc_events IS
    'Sink for pg-cdc-triggers events. One row per change on a tracked table. '
    'See PATTERN.md for invariants (INV-01, INV-02, INV-03) and operation_type semantics.';

-- ===================================================================
-- Step 4: tracked_tables metadata.
--
-- One row per source table under CDC. Written via register_tracked_table()
-- in trigger-functions.sql; writes should be gated similarly to
-- pg-partition-mgmt's two-stage approval workflow if your environment
-- has one.
-- ===================================================================

CREATE TABLE IF NOT EXISTS cdc.tracked_tables (
    tracked_table_id            BIGSERIAL PRIMARY KEY,

    source_schema               TEXT NOT NULL,
    source_table                TEXT NOT NULL,

    -- PK columns captured at registration time; baked into the trigger body
    -- via TG_ARGV so the trigger does not re-query pg_constraint per row.
    -- Changing the source PK requires re-registration; see gotcha G6.
    primary_key_columns         TEXT[] NOT NULL CHECK (array_length(primary_key_columns, 1) > 0),

    -- Reserved for OQ-01 (bulk-operation marker). NULL in v0.1; no trigger
    -- reads this field today. Preserves forward-compat with the SQL Server
    -- analog's change_capture_threshold column.
    change_capture_threshold    INT,

    -- Whether the CDC triggers for this table are active. Setting false
    -- does NOT drop the triggers; it is advisory metadata for operators.
    -- To actually stop capture, drop the triggers via unregister function.
    enabled                     BOOLEAN NOT NULL DEFAULT true,

    created_at                  TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at                  TIMESTAMPTZ NOT NULL DEFAULT now(),

    UNIQUE (source_schema, source_table)
);

COMMENT ON TABLE cdc.tracked_tables IS
    'Registration metadata for tables under CDC. One row per source table. '
    'Written by register_tracked_table(); see trigger-functions.sql.';

-- ===================================================================
-- Step 5: tracked_tables_schema_history.
--
-- Diff-optimized: a new row is inserted only when the columns_json differs
-- from the most recent snapshot for the same table. Downstream consumers
-- that need to interpret an event's payload as-of its created_at join:
--
--   SELECT ...
--   FROM cdc.cdc_events e
--   LEFT JOIN LATERAL (
--       SELECT columns_json
--       FROM cdc.tracked_tables_schema_history h
--       WHERE h.source_schema = e.source_schema
--         AND h.source_table  = e.source_table
--         AND h.captured_at  <= e.created_at
--       ORDER BY h.captured_at DESC
--       LIMIT 1
--   ) schema ON TRUE
-- ===================================================================

CREATE TABLE IF NOT EXISTS cdc.tracked_tables_schema_history (
    history_id       BIGSERIAL PRIMARY KEY,
    source_schema    TEXT NOT NULL,
    source_table     TEXT NOT NULL,

    -- Ordered array of {name, type, nullable} objects. Position matters
    -- only for display; downstream consumers match by column name.
    columns_json     JSONB NOT NULL,

    captured_at      TIMESTAMPTZ NOT NULL DEFAULT now(),

    -- Provenance: who / what asked for this snapshot.
    capture_source   TEXT NOT NULL
        CHECK (capture_source IN ('baseline_scan', 'manual_capture', 'post_ddl_resync')),

    -- Diff-optimization support: fast-skip identical adjacent snapshots.
    CONSTRAINT one_snapshot_per_schema_change UNIQUE (source_schema, source_table, columns_json, captured_at)
);

CREATE INDEX IF NOT EXISTS schema_history_lookup_idx
    ON cdc.tracked_tables_schema_history (source_schema, source_table, captured_at DESC);

COMMENT ON TABLE cdc.tracked_tables_schema_history IS
    'Point-in-time schema snapshots for tracked tables. Diff-optimized: '
    'identical adjacent snapshots are skipped by capture_table_schema().';
