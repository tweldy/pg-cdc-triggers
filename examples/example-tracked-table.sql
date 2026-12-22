-- End-to-end example for pg-cdc-triggers.
--
-- Apply examples/ddl.sql and examples/trigger-functions.sql first, then
-- walk through the steps below.
--
-- This file is intended to be read + run interactively, not applied as
-- a migration. Comments mark each step; SELECTs show what to expect.

-- ===================================================================
-- Step 1: Create a source table to track.
-- ===================================================================

CREATE SCHEMA IF NOT EXISTS app;

CREATE TABLE IF NOT EXISTS app.documents (
    document_id  BIGSERIAL PRIMARY KEY,
    title        TEXT NOT NULL,
    body         JSONB,
    created_at   TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Seed a few pre-existing rows (these will produce B events on baseline).
INSERT INTO app.documents (title, body)
VALUES ('Doc 1', '{"section": "intro"}'::jsonb),
       ('Doc 2', '{"section": "body"}'::jsonb),
       ('Doc 3', '{"section": "conclusion"}'::jsonb);

-- ===================================================================
-- Step 2: Register the source table under CDC.
--
-- This installs the trigger AND captures the initial schema snapshot.
-- ===================================================================

SELECT cdc.register_tracked_table('app', 'documents');

-- Confirm the tracked_tables row:
SELECT source_schema, source_table, primary_key_columns, enabled
FROM   cdc.tracked_tables;
-- Expected: one row for ('app', 'documents') with primary_key_columns = {'document_id'}, enabled = true.

-- Confirm the trigger is present:
SELECT c.relname AS table_name, t.tgname, t.tgenabled
FROM   pg_trigger t
JOIN   pg_class c ON c.oid = t.tgrelid
WHERE  t.tgname = 'cdc_emit_documents';
-- Expected: one row with tgenabled = 'O'.

-- Confirm the initial schema snapshot:
SELECT source_table, capture_source, captured_at,
       jsonb_array_length(columns_json) AS column_count
FROM   cdc.tracked_tables_schema_history
WHERE  source_table = 'documents';
-- Expected: one row, capture_source = 'manual_capture', column_count = 4.

-- ===================================================================
-- Step 3: Run the baseline scan.
--
-- Emits B events for the three pre-existing rows. This is non-trivial
-- against a large source; for tables beyond ~10M rows, replace the
-- OFFSET-based batching in baseline_scan() with keyset pagination.
--
-- IMPORTANT: baseline_scan commits per batch. Run it in autocommit mode
-- (direct psql invocation, not wrapped in BEGIN/COMMIT by a client).
-- ===================================================================

SELECT cdc.baseline_scan('app', 'documents', 10);

-- Inspect the resulting B events:
SELECT event_id, source_table, operation_type, pk_values, change_data
FROM   cdc.cdc_events
WHERE  source_table = 'documents'
ORDER BY event_id;
-- Expected: three rows with operation_type = 'B', pk_values = {"document_id": N},
-- change_data = {"old_row": null, "new_row": {...}}.

-- ===================================================================
-- Step 4: Exercise live INSERT/UPDATE/DELETE.
-- ===================================================================

INSERT INTO app.documents (title, body)
VALUES ('Doc 4 (live)', '{"section": "appendix"}'::jsonb)
RETURNING document_id;
-- Expected sink: one I event for this row.

UPDATE app.documents
SET    title = 'Doc 1 (renamed)'
WHERE  title = 'Doc 1';
-- Expected sink: one U event with old_row.title = 'Doc 1' and new_row.title = 'Doc 1 (renamed)'.

DELETE FROM app.documents WHERE title = 'Doc 2';
-- Expected sink: one D event with old_row showing the pre-delete values,
-- new_row = null.

-- Inspect the resulting events:
SELECT event_id, operation_type, pk_values,
       jsonb_extract_path(change_data, 'old_row', 'title') AS old_title,
       jsonb_extract_path(change_data, 'new_row', 'title') AS new_title
FROM   cdc.cdc_events
WHERE  source_table = 'documents'
ORDER BY event_id;
-- Expected: three B events (from Step 3), one I, one U, one D.

-- ===================================================================
-- Step 5: Exercise schema evolution.
--
-- Add a column to the source; confirm the next event's payload
-- automatically carries the new column (via to_jsonb(NEW)).
-- Then call capture_table_schema to record the new snapshot.
-- ===================================================================

ALTER TABLE app.documents ADD COLUMN notes TEXT;

INSERT INTO app.documents (title, body, notes)
VALUES ('Doc 5 (post-schema-change)', '{}'::jsonb, 'has-notes');

-- Inspect the latest event — new_row should include the "notes" key:
SELECT event_id, operation_type,
       change_data -> 'new_row' AS new_row
FROM   cdc.cdc_events
WHERE  source_table = 'documents'
ORDER BY event_id DESC
LIMIT 1;
-- Expected: new_row includes "notes": "has-notes".

-- Capture the new schema snapshot:
SELECT cdc.capture_table_schema('app', 'documents', 'post_ddl_resync');
-- Expected: returns true (new snapshot inserted because columns_json differs).

-- Call it again with no DDL in between:
SELECT cdc.capture_table_schema('app', 'documents', 'manual_capture');
-- Expected: returns false (diff-optimization — no new row inserted).

-- Confirm snapshot history:
SELECT history_id, capture_source, captured_at,
       jsonb_array_length(columns_json) AS column_count
FROM   cdc.tracked_tables_schema_history
WHERE  source_table = 'documents'
ORDER BY captured_at;
-- Expected: two rows:
--   1. capture_source = 'manual_capture', column_count = 4 (from Step 2 registration)
--   2. capture_source = 'post_ddl_resync', column_count = 5 (from the ADD COLUMN above)

-- ===================================================================
-- Step 6: Verify the deduplication rule after baseline + live race.
-- ===================================================================

-- For each (source_table, pk_values), the earliest-timestamped event wins
-- as "the first time we saw this row." Subsequent U/D events form the live
-- trail. See gotcha G4.
SELECT pk_values,
       min(event_id) AS first_event_id,
       array_agg(operation_type ORDER BY event_id) AS operation_trail
FROM   cdc.cdc_events
WHERE  source_table = 'documents'
GROUP BY pk_values
ORDER BY first_event_id;
-- Expected trails:
--   Doc 1 (renamed): B, U
--   Doc 2:           B, D    (now a tombstone)
--   Doc 3:           B
--   Doc 4 (live):    I       (never saw a B; was inserted after baseline window)
--   Doc 5 (post):    I

-- ===================================================================
-- Step 7: Unregister.
-- ===================================================================

SELECT cdc.unregister_tracked_table('app', 'documents');

-- Confirm the trigger is dropped:
SELECT count(*) FROM pg_trigger WHERE tgname = 'cdc_emit_documents';
-- Expected: 0.

-- Confirm the tracked_tables row is marked disabled (not deleted; historical
-- metadata preserved):
SELECT source_table, enabled FROM cdc.tracked_tables WHERE source_table = 'documents';
-- Expected: enabled = false.
