# Pattern: Trigger-based CDC in PostgreSQL — row-level JSON event emission to a configurable sink

**Pattern id:** `pg-cdc-triggers`
**Version:** 0.1
**Date drafted:** 2026-12-22
**Environment drafted against:** PostgreSQL 16.x
**Evidence status:** `author_reported` — cleanroom extraction of a shape the author has run in production; not re-executed end-to-end from the files in this repo
**Scope:** per-row AFTER triggers; operation types `I` / `U` / `D` + `B` (baseline). Bulk-operation markers and DDL-driven schema markers are honest-scope open questions (OQ-01, OQ-02).
**Authors:** TJ Weldy (hypothesis, environment experience); Claude Opus 4.7 (prose, structure, extraction)

## Problem shape — exit here if this isn't yours

You run a PostgreSQL database that is the system of record for data other systems need a continuous view of — a data lake, an analytics warehouse, a replica, a downstream search index, an archival store. You need **change data capture (CDC)**: every insert, update, and delete on a tracked table becomes a durable event that a downstream consumer can read.

You want the capture to live inside PostgreSQL rather than in an external agent (a Debezium, a logical-replication subscriber, a WAL-reader). Reasons this is sometimes the right choice:

- **Managed-service PostgreSQL** (RDS, Cloud SQL, Azure Database) may not give you WAL-sender access or may make it operationally expensive.
- **Trigger-based CDC has transactional fate-sharing with the source write**: if the trigger fails, the source INSERT rolls back. Some use cases (audit trails that must not drop events) want exactly that guarantee.
- **The pattern is easy to adopt one table at a time**, which matters when the organization isn't ready for a database-wide CDC commitment.

You accept the cost:

- Every tracked write pays an in-transaction trigger cost (one `INSERT` into the sink).
- Cross-table event ordering is per-table only. For cross-table ordering you need something else.

## The invariants (INV-01, INV-02, INV-03)

### INV-01 — Every change on a tracked table produces one sink event

> For every row-level change to a table registered in `tracked_tables WHERE enabled = true`, exactly one event row lands in the sink table within the same transaction.

Established by: `AFTER INSERT OR UPDATE OR DELETE FOR EACH ROW` triggers that call a generic `emit_cdc_event()` function, which `INSERT`s into the sink. Shares transactional fate with the source write.

Broken by: a trigger disabled via `ALTER TABLE ... DISABLE TRIGGER`; a replica with `session_replication_role = 'replica'` set without the trigger being `ALWAYS`-fired; sink-insert error (then the source transaction rolls back — this is correct, but the write the application thought succeeded did not).

### INV-02 — Each event self-describes its origin and operation

> Every sink row carries: `source_schema`, `source_table`, `operation_type` (one of `I` / `U` / `D` / `B`), the primary-key values of the affected row, and the row-state payload as JSONB.

Established by: the trigger function constructs the sink row from `TG_TABLE_SCHEMA`, `TG_TABLE_NAME`, `TG_OP`, and `to_jsonb(NEW)` / `to_jsonb(OLD)`.

Broken by: a source table without a declared primary key (the PK-lookup at trigger-create time fails fast); schema change on the source that adds or removes columns — payload shape evolves but the event-level columns stay stable.

### INV-03 — Operation-type semantics are explicit

`I` / `U` / `D` / `B` (and the gap where `S` is NOT used):

- **`I` (Insert)** — row is being created. Payload `new_row` carries the inserted values; `old_row` is `null`. The pre-state is known-nonexistent.
- **`U` (Update)** — row is being updated. Payload carries both `old_row` and `new_row`.
- **`D` (Delete)** — row is being deleted. Payload `old_row` carries the pre-delete values; `new_row` is `null`.
- **`B` (Baseline)** — row was present in the source table at the time of the initial backfill scan. Payload carries `new_row` as the snapshot; `old_row` is `null`. **Distinguished from `I`** because for `B`, the pre-state is *not* known-nonexistent — the row existed before CDC capture started. Downstream consumers that care about "when did this row first appear" need this distinction.
- **`S` (Schema)** — NOT emitted by this pattern in v0.1. Schema changes are captured via the separate `tracked_tables_schema_history` table on an operator-driven cadence (manual function call or cron), not inside the event stream. See OQ-02.

Established by: the trigger function sets `operation_type` based on `TG_OP`; the baseline-scan function sets it to `B`.

## When to use

- "I need PostgreSQL CDC and the capture layer must live in Postgres."
- "I want per-row event emission with a JSON payload."
- "I want triggers generated from metadata (a `tracked_tables` table), not hand-written per source table."
- "I want schema changes on tracked tables to show up in the event payload automatically because the payload is JSONB" — this works; new columns appear in `new_row` without any code change.
- "I need transactional fate-sharing: if the capture fails, the source write fails."

## When NOT to use

- The source database does not allow user-defined triggers.
- Write volume is so high that the per-row sink-insert cost is unacceptable. Measure before deciding.
- You need millisecond event latency with cross-table ordering guarantees. This pattern gives per-table order; cross-table order needs a separate mechanism.
- You need "capture-only; never affect the source transaction" semantics. Trigger-based CDC shares transactional fate.
- **You need bulk-operation summary events** instead of one event per affected row for very large DELETE / UPDATE statements. v0.1 emits one event per row; the bulk-marker approach is OQ-01.

## Composition

- With [`pg-partition-unique-pk`](https://github.com/tweldy/pg-partition-unique-pk): the sink table is a good candidate for range partitioning by `created_at` to support rolling retention. Old partitions get dropped after downstream has confirmed extract.
- With [`pg-partition-mgmt`](https://github.com/tweldy/pg-partition-mgmt): if the sink needs to be multi-tenant (one partition per tenant for event isolation), register the sink in `managed_partitions`.
- With a future **`events-to-iceberg`** pattern: drain the sink to Apache Iceberg on object storage for durable analytics.
- With the SQL Server sibling **`sqlserver-cdc-triggers`** (planned): cross-engine portability of the CDC-via-triggers shape is testable once both exist.

## Approach

### 1. Create the sink table and metadata tables

See `examples/ddl.sql`. Three tables:

- **`cdc_events`** — the sink. Columns: `event_id BIGSERIAL`, `source_schema`, `source_table`, `operation_type CHAR(1)` with `CHECK ∈ {I, U, D, B}`, `pk_values JSONB`, `change_data JSONB`, `created_at TIMESTAMPTZ`. Primary key depends on whether you partition the sink; see Decision 2.
- **`tracked_tables`** — the registration metadata. Columns include `source_schema`, `source_table`, `primary_key_columns TEXT[]`, `change_capture_threshold INT` (reserved for OQ-01; nullable in v0.1), `enabled BOOLEAN`.
- **`tracked_tables_schema_history`** — periodic schema snapshots. Columns include `source_schema`, `source_table`, `columns_json JSONB`, `captured_at TIMESTAMPTZ`, `capture_source TEXT` (one of `baseline_scan` / `manual_capture` / `post_ddl_resync`).

### 2. Define the generic emit function

See `examples/trigger-functions.sql`. Shape:

- `SECURITY DEFINER` function owned by a dedicated role with INSERT on the sink and USAGE on its schema.
- Takes no parameters; reads `TG_OP`, `TG_TABLE_SCHEMA`, `TG_TABLE_NAME`, and the trigger-argument list via `TG_ARGV` to get the PK column names (baked in at trigger-create time, see step 4).
- Constructs `pk_values` by projecting the PK columns from `NEW` (or `OLD` on DELETE) using `jsonb_build_object`.
- Constructs `change_data` with `{"old_row": to_jsonb(OLD), "new_row": to_jsonb(NEW)}` — nulls on either side depending on `TG_OP`.
- Inserts one row into the sink.

### 3. Define the registration function

See `examples/trigger-functions.sql`. Shape:

- Takes a `source_schema`, `source_table` as input.
- Looks up the source table's primary-key column list from `pg_constraint`. Fails fast if no PK exists.
- Inserts (or updates) a `tracked_tables` row with the PK columns captured.
- Emits the per-table trigger DDL via `EXECUTE format(...)` — one `CREATE TRIGGER` statement per source table, with the PK column names baked in as `TG_ARGV` values.
- Captures an initial schema snapshot into `tracked_tables_schema_history` (`capture_source = 'manual_capture'`).

### 4. Define the baseline-scan function

See `examples/trigger-functions.sql`. Shape:

- Takes a `source_schema`, `source_table`, `batch_size`.
- Reads from the source in batches ordered by PK; for each batch, `INSERT INTO cdc_events SELECT ...` with `operation_type = 'B'` and the row contents as `new_row`.
- Resumable via a last-PK checkpoint (similar to `pg-partition-unique-pk`'s migration.py).
- Not transactional with live writes — the baseline scan runs after the trigger is installed, so a row that is INSERTed after the trigger was installed will produce an `I` event AND may appear in the baseline scan. Consumers must deduplicate on `(source_table, pk_values)` keeping the earliest-timestamped event.

### 5. Define the schema-capture function

See `examples/trigger-functions.sql`. Shape:

- Takes a `source_schema`, `source_table`, and a `capture_source` enum value.
- Reads `pg_attribute` + `pg_type` for the current column list.
- Inserts one row into `tracked_tables_schema_history` only if the resulting `columns_json` differs from the most recent snapshot for that table (diff-optimized storage).
- Called by the operator after any DDL that changes a tracked table, OR by a scheduled cron that polls.

## Operational doctrine: schema changes on tracked tables

Because the payload is JSONB and built from `to_jsonb(NEW)`, schema changes to the source table (new columns, renamed columns, dropped columns) **propagate automatically to the event stream without any code change**. This is a feature of the JSONB-payload shape. The flip side: downstream consumers need to know the schema of each source table **as of a point in time** so they can correctly interpret the JSON.

The pattern's answer: periodic schema snapshots in `tracked_tables_schema_history` with explicit `captured_at` and `capture_source`. A consumer joining an event to the applicable schema snapshot uses `captured_at <= event.created_at`, newest wins.

**Discipline:**

1. Any DDL on a tracked source table (`ALTER TABLE ... ADD COLUMN`, `DROP COLUMN`, `RENAME COLUMN`) must be followed by a call to `capture_table_schema(source_schema, source_table, 'post_ddl_resync')`. Make this a convention in your migration workflow.
2. A scheduled cron also runs `capture_table_schema(..., 'manual_capture')` periodically as a defense-in-depth catch for forgotten-post-DDL calls.
3. DDL that silently reorders columns (not possible via `ALTER` directly but possible via `pg_dump`/restore cycles) can produce misleading snapshots; don't use binary-column-order for anything load-bearing.

## Open questions (OQ-01, OQ-02, OQ-03)

### OQ-01 — Bulk-operation summary events (operation_type `B`-for-bulk vs row-level)

**Surface area:** very large DELETE or UPDATE statements (`DELETE FROM huge_table WHERE condition`, 1M+ rows) produce 1M+ sink rows via row-level triggers. The sink INSERT cost is multiplied by the event count. For some workloads this is correct (every row change must be captured); for others, downstream could tolerate a single "bulk operation happened against this table at this timestamp with this WHERE clause" marker and would re-read the base state separately.

**SQL Server analog:** the sibling [`sqlserver-cdc-triggers` concept, drafted in a DEVOPS_5000 queue architecture](https://github.com/ascendsoftware/dl-data-pipelines/tree/DEVOPS_5000_tweldy_partition_cdr_daily/dbsyncer/flyway/sql_server/devops_5000) carries a `change_capture_threshold` column on the tracked-tables metadata and emits a separate `B`-for-bulk operation marker when a statement affects more rows than the threshold. The PG analog would use `tracked_tables.change_capture_threshold` (reserved for this in the v0.1 schema) plus a BEFORE STATEMENT trigger that counts affected rows and either enables or disables the per-row AFTER triggers for the remainder of the statement.

**Deferred because:** the PG implementation path uses transition tables and statement-level trigger cooperation, which is implementable but not simple, and the SQL Server analog is not yet published as a cross-reference. The `change_capture_threshold` column exists in the v0.1 schema as a forward-compatible placeholder; it is read by no trigger today.

**Revisit when:** a published workload needs it AND the SQL Server sibling pattern lands so cross-engine portability can be designed in rather than retrofitted.

### OQ-02 — DDL event triggers for automatic schema capture

**Surface area:** the pattern relies on operator discipline to call `capture_table_schema` after DDL. PostgreSQL event triggers (`CREATE EVENT TRIGGER ... ON ddl_command_end`) could, in principle, invoke the capture function automatically.

**Deferred because:** event triggers interact non-trivially with replication, extension-managed DDL, and pg_restore. The behavior differs across PG versions. The honest-scope answer for v0.1 is the periodic-snapshot approach with operator discipline; the event-trigger refinement is an add-on that doesn't compromise the pattern if omitted.

**Revisit when:** a user environment benefits from automatic post-DDL capture AND the event-trigger interactions have been characterized on the target PG version.

### OQ-03 — Replica-role trigger firing

**Surface area:** triggers do not fire by default when `session_replication_role = 'replica'`. Logical replicas and some ETL tools set this. A CDC trigger that must fire for ALL writes (including replication-applied writes) must be declared with `ENABLE ALWAYS TRIGGER`.

**v0.1 takes no explicit position** because the semantics of "should CDC fire for replication-applied writes" is use-case-dependent. The pattern names the knob; the consumer chooses.

**Revisit when:** a canonical answer emerges for the pattern's most common deployment shapes, OR when enough users ask for guidance to make a recommendation worth publishing.

## Required decisions (user-specific)

### Decision 1: Sink table partitioning

- What informs: event volume, retention requirements, downstream extract cadence.
- Default: partition by `created_at` with daily or hourly granularity, using [`pg-partition-unique-pk`](https://github.com/tweldy/pg-partition-unique-pk) to set up the shape. Drops old partitions as an O(1) metadata operation once downstream has extracted.
- Alternative: non-partitioned if event volume is low and retention is managed by external archive. Simpler mental model; harder to retire old data cheaply.

### Decision 2: Primary key on the sink

- **If partitioned by `created_at`:** `PRIMARY KEY (event_id, created_at)`. The compound PK satisfies PG's partition-key-in-PK requirement (INV-01 analog from `pg-partition-unique-pk`). Practical `event_id` uniqueness depends on sequence discipline.
- **If not partitioned:** `PRIMARY KEY (event_id)`. Simpler.

### Decision 3: JSONB vs JSON for payload

- Default: JSONB. Compressed storage, indexable, operator access.
- Alternative: JSON (text storage, no indexing). Useful only if you care about preserving exact key order for some downstream consumer that treats JSON as ordered. Rare.

### Decision 4: Trigger timing — BEFORE vs AFTER

- Default: AFTER. The source row is already written when the trigger fires; the event snapshot reflects final state.
- Alternative: BEFORE. Useful if you want to VETO the source write based on the CDC capture succeeding — but note that the trigger already shares transactional fate, so a sink-insert failure in an AFTER trigger also rolls back the source write. BEFORE is rarely the right choice for CDC.

### Decision 5: `session_replication_role = 'replica'` behavior

- Default: triggers do NOT fire on replication-applied writes (the PG default). Appropriate when CDC captures primary-side writes only.
- Alternative: declare triggers as `ENABLE ALWAYS` so they fire on replica writes too. Appropriate for audit-trail use cases where every write must be captured regardless of origin.

## Reference implementation

See `examples/`:

- `ddl.sql` — `cdc_events` sink shape, `tracked_tables` metadata, `tracked_tables_schema_history`. Includes operation_type CHECK on `{I, U, D, B}`.
- `trigger-functions.sql` — generic `emit_cdc_event()`, `register_tracked_table(source_schema, source_table)`, `baseline_scan(source_schema, source_table, batch_size)`, `capture_table_schema(source_schema, source_table, capture_source)`.
- `example-tracked-table.sql` — walkthrough: register a source table, do an initial baseline scan, make a few INSERT/UPDATE/DELETE operations, verify the event stream.

## Verification

1. **Sink shape:** `cdc_events` DDL applies cleanly; the `operation_type` CHECK accepts `I`, `U`, `D`, `B` and nothing else.
2. **Registration:** `register_tracked_table('app', 'documents')` succeeds on a table with a PK; fails fast on a table without a PK.
3. **Per-row emission:** INSERT a row into the registered table; confirm one `I` event appears. UPDATE; confirm one `U` event. DELETE; confirm one `D` event.
4. **Baseline scan:** run `baseline_scan` against a table with rows pre-registration; confirm `B` events appear for each row.
5. **Transactional fate-sharing:** force a sink-insert failure (e.g., sink full, unique-key violation on a scratch unique constraint); confirm the source INSERT rolls back.
6. **Schema snapshot:** `ALTER TABLE app.documents ADD COLUMN notes TEXT`; call `capture_table_schema(..., 'post_ddl_resync')`; confirm a new `tracked_tables_schema_history` row appears. Call it again with no DDL in between; confirm **no** new row appears (diff-optimized storage).
7. **Deduplication rule:** after a baseline scan on a live table, confirm the `(source_table, pk_values)` dedup rule (earliest-timestamp wins) resolves races between `B` from scan and `I` from live writes.

## Gotchas

See `gotchas.md`. Highlights:

- **G1:** `ALTER TABLE ... DISABLE TRIGGER` silently breaks INV-01. Audit trigger status; alert on disabled triggers for tracked tables.
- **G2:** `session_replication_role = 'replica'` silently breaks INV-01 unless triggers are declared `ENABLE ALWAYS`. See OQ-03.
- **G3:** `to_jsonb(NEW)` coerces types with specific rules (`numeric` becomes JSON number, `bytea` becomes `\x`-prefixed hex string, `jsonb` columns are inlined). Downstream parsers must know this.
- **G4:** The baseline scan races live writes; dedup on `(source_table, pk_values)` earliest-wins.
- **G5:** Sink-insert failure rolls back the source write (fate-sharing). This is correct, but surprising when the application thought its write succeeded.
- **G6:** PK column list is baked into the trigger body at registration time. If you change the source PK, you must re-register (drop + create trigger).
- **G7:** Schema changes to the source produce JSON payloads with new keys automatically. Downstream must tolerate unknown keys or crash — your call which.

## Portability

See `portability.md`. PostgreSQL 10+ (declarative partitioning and `to_jsonb()` combination). Cross-engine portability of the SHAPE is possible; the sibling `sqlserver-cdc-triggers` pattern (planned) tests this. Within Postgres, deployment portability (RDS vs. self-hosted vs. Aurora) is expected but not yet demonstrated from the published files.

## Edge cases not covered in v0.1

- Bulk-operation summary events (OQ-01).
- Automatic post-DDL schema capture via event triggers (OQ-02).
- Explicit position on replication-replica trigger firing (OQ-03).
- Materialized-view refresh capture. MATERIALIZED VIEW refreshes do not fire per-row triggers; they are table-level operations.
- Partitioned source tables. Triggers on the parent fire for inserts into partitions (PG 11+ behavior); older versions require per-partition trigger. The pattern assumes PG 11+ for this reason.
- Column-level CDC (only changed columns captured). This pattern emits the full row. Column-diff is downstream work.

## What is intentionally NOT in this pattern

- A specific downstream consumer. The pattern produces events into a Postgres sink; where they go next is a separate pattern.
- Guarantees about external delivery (exactly-once, at-least-once). Events land in the sink with the source transaction's fate; what happens after is the consumer's concern.
- WAL-based CDC. This pattern is trigger-based. WAL-based (logical decoding) is a different pattern with different trade-offs. See `pg-cdc-wal` (planned).
