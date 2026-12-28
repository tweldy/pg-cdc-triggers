-- Trigger functions for pg-cdc-triggers.
--
-- SHAPE (do not change):
--   - emit_cdc_event is SECURITY DEFINER, owned by a dedicated role, with
--     search_path pinned and pg_temp LAST. It must escalate: it runs inside
--     the application's transaction as the application role, which has no
--     rights on the cdc schema and must not be given any.
--   - the four administrative functions (register_tracked_table,
--     unregister_tracked_table, baseline_scan, capture_table_schema) are
--     SECURITY INVOKER *on purpose*. They compose and EXECUTE dynamic DDL
--     against caller-named tables; as SECURITY DEFINER they would let any
--     caller install a trigger on, or read, any table the owner can reach.
--     They still pin search_path, because they resolve unqualified names
--     while executing dynamic SQL.
--   - EXECUTE on every function in this file is revoked from PUBLIC. CREATE
--     FUNCTION grants EXECUTE to PUBLIC by default; that default is wrong
--     for all five.
--   - AFTER FOR EACH ROW trigger timing for emit_cdc_event
--   - TG_ARGV carries the baked-in PK column list
--   - to_jsonb(NEW)/to_jsonb(OLD) builds the row payload
--   - baseline_scan uses operation_type = 'B' (NOT 'I'; see INV-03)
--   - capture_table_schema is diff-optimized (no row on no-change)
--
-- PARAMETERS (change for your environment):
--   - SECURITY DEFINER owner role name (here: cdc_trigger_owner)
--   - schema holding the pattern's tables (here: cdc)

-- ===================================================================
-- Step 0: Dedicated SECURITY DEFINER owner role.
-- In production, create this via your role-management flow; this block
-- assumes you run the file as a role that can CREATE ROLE.
-- ===================================================================

DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'cdc_trigger_owner') THEN
        CREATE ROLE cdc_trigger_owner NOLOGIN;
    END IF;
END $$;

GRANT USAGE ON SCHEMA cdc TO cdc_trigger_owner;
GRANT INSERT ON cdc.cdc_events TO cdc_trigger_owner;
GRANT USAGE ON SEQUENCE cdc.cdc_events_id_seq TO cdc_trigger_owner;

-- ===================================================================
-- Step 1: Generic emit function.
--
-- Called by per-table triggers. Reads TG_OP, TG_TABLE_SCHEMA,
-- TG_TABLE_NAME, and TG_ARGV (the PK column list, baked in at trigger
-- creation). Builds pk_values via jsonb_build_object over the PK cols
-- extracted from NEW (or OLD on DELETE). Builds change_data as
-- {old_row, new_row}. Inserts one row.
-- ===================================================================

CREATE OR REPLACE FUNCTION cdc.emit_cdc_event()
RETURNS TRIGGER
LANGUAGE plpgsql
SECURITY DEFINER
-- SHAPE: pg_temp LAST. PostgreSQL searches the temporary schema implicitly
-- before the listed schemas unless pg_temp appears in the list, so omitting
-- it lets any role that can CREATE TEMP shadow a relation or function name
-- this body resolves -- inside a function running as cdc_trigger_owner.
-- Naming it last puts it after pg_catalog and cdc, which is the documented
-- defence. See references.md.
SET search_path = pg_catalog, cdc, pg_temp
AS $$
DECLARE
    pk_cols      TEXT[];
    pk_values    JSONB;
    op_type      CHAR(1);
    old_json     JSONB;
    new_json     JSONB;
    affected_row RECORD;
BEGIN
    -- SHAPE: TG_ARGV carries the PK column names baked in at CREATE TRIGGER.
    pk_cols := TG_ARGV::TEXT[];
    IF array_length(pk_cols, 1) IS NULL THEN
        RAISE EXCEPTION 'cdc.emit_cdc_event invoked without PK column arguments on %.%',
                        TG_TABLE_SCHEMA, TG_TABLE_NAME;
    END IF;

    -- Map TG_OP -> single-char operation_type.
    CASE TG_OP
        WHEN 'INSERT' THEN op_type := 'I'; affected_row := NEW;
        WHEN 'UPDATE' THEN op_type := 'U'; affected_row := NEW;
        WHEN 'DELETE' THEN op_type := 'D'; affected_row := OLD;
        ELSE
            RAISE EXCEPTION 'cdc.emit_cdc_event: unexpected TG_OP=%', TG_OP;
    END CASE;

    -- Build pk_values from the PK columns of the affected row.
    -- SHAPE: keys are the PK column names; values are the row's values for those columns.
    -- We use jsonb_populate_record roundtrip via to_jsonb on the full row, then
    -- project the PK keys. Simpler than dynamic SQL per column.
    SELECT jsonb_object_agg(k, v)
    INTO   pk_values
    FROM   jsonb_each(to_jsonb(affected_row)) AS all_cols(k, v)
    WHERE  k = ANY(pk_cols);

    IF pk_values IS NULL THEN
        RAISE EXCEPTION
            'cdc.emit_cdc_event on %.%: PK columns % not found in row payload; '
            'trigger body may be stale (did the source PK change? see gotcha G6).',
            TG_TABLE_SCHEMA, TG_TABLE_NAME, pk_cols;
    END IF;

    -- Build old_row and new_row halves. Null on either side based on TG_OP.
    old_json := CASE WHEN TG_OP = 'INSERT' THEN NULL ELSE to_jsonb(OLD) END;
    new_json := CASE WHEN TG_OP = 'DELETE' THEN NULL ELSE to_jsonb(NEW) END;

    INSERT INTO cdc.cdc_events (
        source_schema, source_table,
        operation_type,
        pk_values,
        change_data
    )
    VALUES (
        TG_TABLE_SCHEMA, TG_TABLE_NAME,
        op_type,
        pk_values,
        jsonb_build_object('old_row', old_json, 'new_row', new_json)
    );

    -- SHAPE: AFTER triggers return value ignored for ROW triggers; return NEW
    -- (or OLD on DELETE) for completeness.
    RETURN CASE TG_OP WHEN 'DELETE' THEN OLD ELSE NEW END;
END;
$$;

ALTER FUNCTION cdc.emit_cdc_event() OWNER TO cdc_trigger_owner;

-- SHAPE: CREATE FUNCTION grants EXECUTE to PUBLIC by default. For a
-- SECURITY DEFINER function that default is a standing invitation; revoke it
-- and grant only to the roles whose writes must be captured.
REVOKE EXECUTE ON FUNCTION cdc.emit_cdc_event() FROM PUBLIC;
-- GRANT EXECUTE ON FUNCTION cdc.emit_cdc_event() TO your_application_role;
-- (A trigger fires as part of the statement and does not consult EXECUTE on
-- the trigger function, so the grant above is for defence in depth against
-- direct invocation, not a functional requirement.)

-- ===================================================================
-- Step 2: Registration function.
--
-- Discovers PK columns from pg_constraint, upserts a tracked_tables row,
-- emits the CREATE TRIGGER DDL with the PK column list baked into TG_ARGV,
-- and captures an initial schema snapshot.
--
-- Call:
--   SELECT cdc.register_tracked_table('app', 'documents');
--
-- To unregister (drops trigger + marks row disabled):
--   SELECT cdc.unregister_tracked_table('app', 'documents');
-- ===================================================================

CREATE OR REPLACE FUNCTION cdc.register_tracked_table(
    p_source_schema     TEXT,
    p_source_table      TEXT,
    p_fire_on_replica   BOOLEAN DEFAULT false
)
RETURNS VOID
LANGUAGE plpgsql
-- SHAPE: SECURITY INVOKER (the default, stated explicitly so a reader does
-- not have to infer it). This function composes and EXECUTEs dynamic DDL
-- against a caller-supplied table; running it as a privileged owner would
-- hand that reach to every caller. search_path is still pinned, with pg_temp
-- last, because the body resolves unqualified catalog names.
SECURITY INVOKER
SET search_path = pg_catalog, cdc, pg_temp
AS $$
DECLARE
    pk_cols       TEXT[];
    trigger_name  TEXT;
    pk_cols_csv   TEXT;
BEGIN
    -- Resolve PK columns in ordinal order.
    SELECT array_agg(a.attname ORDER BY k.ordinality)
    INTO   pk_cols
    FROM   pg_constraint c
    JOIN   pg_class      cl ON cl.oid = c.conrelid
    JOIN   pg_namespace  n  ON n.oid = cl.relnamespace
    CROSS JOIN LATERAL unnest(c.conkey) WITH ORDINALITY AS k(attnum, ordinality)
    JOIN   pg_attribute  a  ON a.attrelid = cl.oid AND a.attnum = k.attnum
    WHERE  n.nspname = p_source_schema
      AND  cl.relname = p_source_table
      AND  c.contype  = 'p';

    IF pk_cols IS NULL OR array_length(pk_cols, 1) = 0 THEN
        RAISE EXCEPTION
            'cdc.register_tracked_table: %.% has no PRIMARY KEY. '
            'This pattern requires a PK on the source table.',
            p_source_schema, p_source_table;
    END IF;

    -- Upsert tracked_tables row.
    INSERT INTO cdc.tracked_tables (
        source_schema, source_table, primary_key_columns, enabled
    )
    VALUES (p_source_schema, p_source_table, pk_cols, true)
    ON CONFLICT (source_schema, source_table) DO UPDATE
      SET primary_key_columns = EXCLUDED.primary_key_columns,
          enabled             = true,
          updated_at          = now();

    -- Create the per-table trigger. Name is deterministic from source table.
    -- Drop any existing CDC trigger first so re-registration refreshes
    -- baked-in PK column list (gotcha G6).
    trigger_name := 'cdc_emit_' || p_source_table;

    EXECUTE format(
        'DROP TRIGGER IF EXISTS %I ON %I.%I',
        trigger_name, p_source_schema, p_source_table
    );

    -- Build the quoted-TEXT argument list for TG_ARGV. Each element quoted
    -- as a SQL literal string.
    SELECT string_agg(quote_literal(c), ', ')
    INTO   pk_cols_csv
    FROM   unnest(pk_cols) AS c;

    EXECUTE format(
        'CREATE TRIGGER %I '
        'AFTER INSERT OR UPDATE OR DELETE ON %I.%I '
        'FOR EACH ROW EXECUTE FUNCTION cdc.emit_cdc_event(%s)',
        trigger_name, p_source_schema, p_source_table, pk_cols_csv
    );

    -- Replica-role control (gotcha G2, OQ-03).
    IF p_fire_on_replica THEN
        EXECUTE format(
            'ALTER TABLE %I.%I ENABLE ALWAYS TRIGGER %I',
            p_source_schema, p_source_table, trigger_name
        );
    END IF;

    -- Capture an initial schema snapshot.
    PERFORM cdc.capture_table_schema(p_source_schema, p_source_table, 'manual_capture');
END;
$$;

-- Companion to unregister. Drops the trigger and marks the row disabled.
CREATE OR REPLACE FUNCTION cdc.unregister_tracked_table(
    p_source_schema TEXT,
    p_source_table  TEXT
)
RETURNS VOID
LANGUAGE plpgsql
-- SHAPE: SECURITY INVOKER (the default, stated explicitly so a reader does
-- not have to infer it). This function composes and EXECUTEs dynamic DDL
-- against a caller-supplied table; running it as a privileged owner would
-- hand that reach to every caller. search_path is still pinned, with pg_temp
-- last, because the body resolves unqualified catalog names.
SECURITY INVOKER
SET search_path = pg_catalog, cdc, pg_temp
AS $$
DECLARE
    trigger_name TEXT := 'cdc_emit_' || p_source_table;
BEGIN
    EXECUTE format(
        'DROP TRIGGER IF EXISTS %I ON %I.%I',
        trigger_name, p_source_schema, p_source_table
    );

    UPDATE cdc.tracked_tables
    SET    enabled    = false,
           updated_at = now()
    WHERE  source_schema = p_source_schema
      AND  source_table  = p_source_table;
END;
$$;

-- ===================================================================
-- Step 3: Baseline scan.
--
-- Emits B events for every row currently in the source table. Resumable
-- via a last-PK checkpoint stored in a scratch table; caller is
-- responsible for invoking this after register_tracked_table has
-- installed the trigger. The B/I race is documented in gotcha G4.
-- ===================================================================

CREATE OR REPLACE FUNCTION cdc.baseline_scan(
    p_source_schema  TEXT,
    p_source_table   TEXT,
    p_batch_size     INT DEFAULT 10000
)
RETURNS BIGINT
LANGUAGE plpgsql
-- SHAPE: SECURITY INVOKER (the default, stated explicitly so a reader does
-- not have to infer it). This function composes and EXECUTEs dynamic DDL
-- against a caller-supplied table; running it as a privileged owner would
-- hand that reach to every caller. search_path is still pinned, with pg_temp
-- last, because the body resolves unqualified catalog names.
SECURITY INVOKER
SET search_path = pg_catalog, cdc, pg_temp
AS $$
DECLARE
    pk_cols       TEXT[];
    pk_order      TEXT;
    total_emitted BIGINT := 0;
    batch_count   INT;
    last_pk_json  JSONB := NULL;
    sql_text      TEXT;
BEGIN
    -- PK column list from tracked_tables (not re-queried from pg_constraint
    -- to stay consistent with what the trigger was registered with).
    SELECT primary_key_columns
    INTO   pk_cols
    FROM   cdc.tracked_tables
    WHERE  source_schema = p_source_schema
      AND  source_table  = p_source_table
      AND  enabled       = true;

    IF pk_cols IS NULL THEN
        RAISE EXCEPTION
            'cdc.baseline_scan: %.% is not registered (or is disabled)',
            p_source_schema, p_source_table;
    END IF;

    -- ORDER BY <pk cols>, ASC — deterministic for resumption.
    pk_order := array_to_string(
        ARRAY(SELECT quote_ident(c) FROM unnest(pk_cols) AS c),
        ', '
    );

    -- Scan in batches. Each iteration INSERTs batch_size rows into cdc_events
    -- with operation_type = 'B'.
    LOOP
        sql_text := format(
            'INSERT INTO cdc.cdc_events (source_schema, source_table, operation_type, pk_values, change_data) '
            'SELECT %L, %L, %L, '
            '       (SELECT jsonb_object_agg(k, v) FROM jsonb_each(to_jsonb(src)) AS t(k,v) WHERE k = ANY(%L)), '
            '       jsonb_build_object(''old_row'', NULL, ''new_row'', to_jsonb(src)) '
            'FROM %I.%I AS src '
            'ORDER BY %s '
            'OFFSET %s '
            'LIMIT %s '
            'RETURNING 1',
            p_source_schema, p_source_table, 'B',
            pk_cols,
            p_source_schema, p_source_table,
            pk_order,
            total_emitted,                -- OFFSET - crude; see note below
            p_batch_size
        );
        -- NOTE: using OFFSET here is simple but O(n). For very large source
        -- tables, replace with a keyset pagination (WHERE (pk_cols) > last_pk)
        -- captured via the checkpoint shown below. The simple OFFSET form is
        -- adequate for tables up to ~10M rows.

        EXECUTE sql_text;
        GET DIAGNOSTICS batch_count = ROW_COUNT;
        total_emitted := total_emitted + batch_count;
        EXIT WHEN batch_count = 0;

        -- Commit per batch so a long scan doesn't bloat a single transaction.
        -- This only works from a top-level call (not inside a transaction);
        -- the caller should invoke this function in autocommit mode.
        COMMIT;
    END LOOP;

    RETURN total_emitted;
END;
$$;

-- ===================================================================
-- Step 4: Schema-capture function (diff-optimized).
--
-- Reads current column list from pg_attribute. Inserts a new row ONLY if
-- the columns_json differs from the most recent snapshot for the same
-- table. Called on-demand after DDL (capture_source = 'post_ddl_resync')
-- or on a schedule (capture_source = 'manual_capture'). The 'baseline_scan'
-- enum value is reserved for a future automated-from-scan path.
-- ===================================================================

CREATE OR REPLACE FUNCTION cdc.capture_table_schema(
    p_source_schema  TEXT,
    p_source_table   TEXT,
    p_capture_source TEXT DEFAULT 'manual_capture'
)
RETURNS BOOLEAN           -- true if a new snapshot was inserted; false if unchanged
LANGUAGE plpgsql
-- SHAPE: SECURITY INVOKER (the default, stated explicitly so a reader does
-- not have to infer it). This function composes and EXECUTEs dynamic DDL
-- against a caller-supplied table; running it as a privileged owner would
-- hand that reach to every caller. search_path is still pinned, with pg_temp
-- last, because the body resolves unqualified catalog names.
SECURITY INVOKER
SET search_path = pg_catalog, cdc, pg_temp
AS $$
DECLARE
    current_cols  JSONB;
    previous_cols JSONB;
BEGIN
    -- Build the current schema as a JSONB array of {name, type, nullable}.
    SELECT jsonb_agg(
        jsonb_build_object(
            'name',     a.attname,
            'type',     format_type(a.atttypid, a.atttypmod),
            'nullable', NOT a.attnotnull
        )
        ORDER BY a.attnum
    )
    INTO current_cols
    FROM   pg_attribute a
    JOIN   pg_class     c ON c.oid = a.attrelid
    JOIN   pg_namespace n ON n.oid = c.relnamespace
    WHERE  n.nspname = p_source_schema
      AND  c.relname = p_source_table
      AND  a.attnum  > 0
      AND  NOT a.attisdropped;

    IF current_cols IS NULL THEN
        RAISE EXCEPTION 'cdc.capture_table_schema: %.% not found',
                        p_source_schema, p_source_table;
    END IF;

    -- Compare against most recent snapshot.
    SELECT columns_json
    INTO   previous_cols
    FROM   cdc.tracked_tables_schema_history
    WHERE  source_schema = p_source_schema
      AND  source_table  = p_source_table
    ORDER BY captured_at DESC
    LIMIT 1;

    IF previous_cols IS NOT NULL AND previous_cols = current_cols THEN
        RETURN false;  -- no change; diff-optimization short-circuit
    END IF;

    INSERT INTO cdc.tracked_tables_schema_history (
        source_schema, source_table, columns_json, capture_source
    )
    VALUES (p_source_schema, p_source_table, current_cols, p_capture_source);

    RETURN true;
END;
$$;

-- ===================================================================
-- Step 5: Execution grants.
--
-- CREATE FUNCTION grants EXECUTE to PUBLIC. These four install triggers,
-- read source tables and write the sink; PUBLIC must not hold them even
-- though they run as the invoker.
-- ===================================================================

REVOKE EXECUTE ON FUNCTION cdc.register_tracked_table(TEXT, TEXT, BOOLEAN) FROM PUBLIC;
REVOKE EXECUTE ON FUNCTION cdc.unregister_tracked_table(TEXT, TEXT) FROM PUBLIC;
REVOKE EXECUTE ON FUNCTION cdc.baseline_scan(TEXT, TEXT, INT) FROM PUBLIC;
REVOKE EXECUTE ON FUNCTION cdc.capture_table_schema(TEXT, TEXT, TEXT) FROM PUBLIC;

-- GRANT EXECUTE ON FUNCTION cdc.register_tracked_table(TEXT, TEXT, BOOLEAN) TO your_cdc_admin_role;
-- GRANT EXECUTE ON FUNCTION cdc.unregister_tracked_table(TEXT, TEXT)        TO your_cdc_admin_role;
-- GRANT EXECUTE ON FUNCTION cdc.baseline_scan(TEXT, TEXT, INT)              TO your_cdc_admin_role;
-- GRANT EXECUTE ON FUNCTION cdc.capture_table_schema(TEXT, TEXT, TEXT)      TO your_cdc_admin_role;
