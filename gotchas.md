# Gotchas — pg-cdc-triggers

Structured records for known failure modes. PG-version-sensitive claims are annotated.

## G1 — `ALTER TABLE ... DISABLE TRIGGER` silently breaks INV-01

**Evidence:** `author_reported` — not mechanically verified. No reproduction harness exists for this pattern yet.

- **What:** PostgreSQL allows triggers to be disabled per-table via `ALTER TABLE ... DISABLE TRIGGER <name>` or `ALTER TABLE ... DISABLE TRIGGER ALL`. The source table continues to accept writes; the CDC event is not produced. INV-01 (every tracked change produces one sink event) is silently broken; downstream sees nothing wrong until the gap is noticed in an audit.
- **When it bites:** someone disables a trigger "just for this migration," forgets to re-enable, and CDC drifts. A `pg_dump --disable-triggers` restore leaves the database in a trigger-disabled state until the explicit re-enable step runs.
- **How to detect:**
  ```sql
  SELECT c.relname AS table_name, t.tgname, t.tgenabled
  FROM pg_trigger t
  JOIN pg_class c ON c.oid = t.tgrelid
  WHERE t.tgname LIKE 'cdc_%'
    AND t.tgenabled != 'O';  -- 'O' = enabled in origin session_replication_role
  ```
  Add this to scheduled monitoring; alert on any non-`O` result.
- **Workaround:** operational discipline (every migration that disables triggers explicitly re-enables them) plus the above monitoring query. A stronger variant declares triggers as `ENABLE ALWAYS` which survives `session_replication_role = 'replica'` (G2) but NOT explicit `DISABLE` — there is no "cannot be disabled" option in PostgreSQL.

## G2 — `session_replication_role = 'replica'` silently breaks INV-01

**Evidence:** `author_reported` — not mechanically verified. No reproduction harness exists for this pattern yet.

- **What:** PostgreSQL has a session-level setting `session_replication_role` with three values: `origin` (default), `replica`, `local`. When set to `replica`, triggers do NOT fire unless declared `ENABLE ALWAYS`. Logical replication subscribers, some ETL tools, and certain restore flows set this. INV-01 breaks silently.
- **When it bites:** a logical replication subscriber applies writes to the tracked table. The subscriber session runs with `session_replication_role = 'replica'`. The CDC trigger does not fire. Replicated writes bypass CDC.
- **How to detect:**
  ```sql
  -- Confirm all CDC triggers are declared ENABLE ALWAYS if you want them to fire on replica writes:
  SELECT c.relname AS table_name, t.tgname, t.tgenabled
  FROM pg_trigger t
  JOIN pg_class c ON c.oid = t.tgrelid
  WHERE t.tgname LIKE 'cdc_%';
  -- tgenabled values: 'O' (origin only), 'D' (disabled), 'R' (replica only), 'A' (always)
  ```
- **Workaround:** at trigger-create time, if the CDC must fire on replica writes, declare the trigger as:
  ```sql
  ALTER TABLE <source_table> ENABLE ALWAYS TRIGGER <trigger_name>;
  ```
  The `register_tracked_table` function in `examples/trigger-functions.sql` accepts a `fire_on_replica` parameter that sets this. Default is PG default (origin-only); flip to ALWAYS for audit-trail use cases.
- **Related:** OQ-03.

## G3 — `to_jsonb()` coercion rules surprise downstream parsers

**Evidence:** `author_reported` — not mechanically verified. No reproduction harness exists for this pattern yet.

- **What:** `to_jsonb(NEW)` converts each column according to the type-specific coercion rules in PostgreSQL. Some surprises:
  - `numeric` becomes a JSON number — but values beyond IEEE-754 double precision lose precision on the downstream parse if the consumer uses JavaScript / Python `float`. Consumers that care about full precision must parse `numeric` as a string.
  - `bytea` becomes a JSON string with `\x` prefix followed by hex (e.g., `"\\xdeadbeef"`). Not base64. Downstream parsers expecting base64 get garbage.
  - `jsonb` columns are inlined — the outer JSONB contains the inner JSONB value directly, not as a nested string. This is usually correct, but downstream schemas expecting "payload is always an object" are surprised when a jsonb column is a scalar at the top of the inlined value.
  - `timestamptz` renders in ISO 8601 with offset (`"2026-01-15T00:00:00+00:00"`). `timestamp` (no tz) renders without offset; mixing both in a schema produces inconsistent payloads.
  - `enum` values become JSON strings of the enum label. Not the OID.
  - `citext` becomes JSON string (case preserved as inserted).
- **When it bites:** downstream ingest fails on the first row whose payload contains an unexpected representation; or worse, silently loses precision on numeric columns.
- **How to detect:** emit a test row for each column type your tracked tables use; inspect the resulting JSON; confirm the representation matches what your downstream consumer expects.
- **Workaround:** document the type-to-JSON mapping explicitly in your pipeline's schema contract. If a particular column needs a non-default representation, use an explicit `jsonb_build_object('col_name', <explicit cast>)` approach in a custom trigger body rather than the generic `to_jsonb(NEW)` shape.

## G4 — Baseline scan races live writes; dedup required

**Evidence:** `author_reported` — not mechanically verified. No reproduction harness exists for this pattern yet.

- **What:** The baseline scan function emits `B` events for rows present in the source table at scan time. The trigger emits `I` / `U` / `D` for live writes. The two can race — a row that existed when the scan started and was UPDATEd mid-scan may produce:
  - one `B` event (snapshot from the scan, showing pre-update state)
  - one `U` event (from the trigger, showing the update)
  - possibly no event at all for the pre-update state if the UPDATE happened before the scan reached that row (in which case you get a `B` with the post-update state and the `U` event)
  Ordering between `B` and `I/U/D` for the same `(source_table, pk_values)` is not guaranteed.
- **When it bites:** downstream consumer that assumes one event per row during baseline + live window double-counts or under-counts.
- **How to detect:** after a baseline scan, group by `(source_table, pk_values)` and look for multiple events in the baseline window. Any PK appearing more than once needs the dedup rule applied.
- **Workaround:** adopt the **dedup rule** downstream: for any `(source_table, pk_values)` appearing in both `B` and `I/U/D` within a window, keep **the earliest-timestamped event** that represents the row's first-captured state. Specifically:
  - If the earliest event is `B`, keep it; subsequent `U`/`D` are the live trail.
  - If the earliest event is `I`, keep it; the `B` is redundant (the row was inserted after the baseline window began but before the scan reached it).
  - Treat `D` as a tombstone that supersedes everything earlier for the same PK.
- **Related:** INV-03 — the semantic distinction between `I` and `B` is exactly what the dedup rule needs.

## G5 — Sink-insert failure rolls back the source write (transactional fate-sharing)

**Evidence:** `author_reported` — not mechanically verified. No reproduction harness exists for this pattern yet.

- **What:** The trigger `INSERT INTO cdc_events` runs inside the application's transaction. If the sink insert fails (sink full, unique-key violation, check-constraint violation, deadlock, lock timeout), the source transaction aborts. The application sees the original INSERT fail even though the source table could have accepted it.
- **When it bites:**
  - sink partition missing for `created_at` (range-partitioned sink without a covering partition) — "no partition of relation found for row" fires on every tracked write.
  - sink `operation_type` CHECK violation if the trigger body emits an unexpected value (bug in the trigger function).
  - sink out of disk; sink locked by a long-running DDL.
- **How to detect:** application error logs showing INSERT failures with messages pointing at `cdc_events`. Any such message means a tracked write failed BECAUSE OF the CDC machinery.
- **Workaround:**
  - Keep the sink's partition coverage ahead of `created_at`. If using `pg-partition-unique-pk`, the `create_next_day_partition` job must run reliably.
  - Monitor sink availability (disk, locks) as if it were a tier-1 service — because when it degrades, every tracked write degrades with it.
  - For use cases where the fate-sharing is unacceptable, this pattern is the wrong tool. Use WAL-based CDC.
- **This is correct behavior under INV-01**, not a bug. Transactional fate-sharing is a load-bearing property of the pattern.

## G6 — PK column list is baked in at registration time; PK changes require re-registration

**Evidence:** `author_reported` — not mechanically verified. No reproduction harness exists for this pattern yet.

- **What:** The `register_tracked_table` function reads the source table's PK columns from `pg_constraint` at registration time and bakes those column names into the per-table trigger body (via `TG_ARGV`). If the source PK changes afterward — `ALTER TABLE ... DROP CONSTRAINT`, `ADD CONSTRAINT PRIMARY KEY` — the trigger body is stale. Subsequent events carry wrong `pk_values` or crash on reference to a dropped column.
- **When it bites:** a migration that changes a tracked table's PK. The CDC trigger still runs, still writes to the sink, but the `pk_values` column in the sink is wrong going forward.
- **How to detect:**
  ```sql
  -- Compare the PK columns the trigger has baked in against the current PK:
  SELECT t.tgname,
         c.relname AS table_name,
         t.tgargs  AS trigger_args_bytes
  FROM pg_trigger t
  JOIN pg_class c ON c.oid = t.tgrelid
  WHERE t.tgname LIKE 'cdc_%';
  -- tgargs is a null-terminated byte string of trigger arguments; decode and compare
  -- against pg_constraint for the current PK of the same table.
  ```
  More operationally: whenever anyone touches a tracked table's PK, re-register.
- **Workaround:** unregister + re-register the table after any PK change. The `register_tracked_table` function is idempotent on the tracked_tables row (`ON CONFLICT` update) but drops and recreates the trigger, which refreshes the baked-in PK list.

## G7 — Source schema changes produce new JSON keys automatically; downstream must tolerate

**Evidence:** `author_reported` — not mechanically verified. No reproduction harness exists for this pattern yet.

- **What:** `to_jsonb(NEW)` picks up every column of the source table, including columns added after the trigger was created. When a tracked source table gets `ALTER TABLE ... ADD COLUMN notes TEXT`, the next event's `change_data.new_row` includes `"notes": "..."`.
  - For downstream consumers that **tolerate unknown keys** (ignore them, or carry them as a passthrough blob), this is a feature — no code change needed on the consumer when the source schema evolves.
  - For downstream consumers that **reject unknown keys** (strict schema validation, typed deserializer), the first event after `ALTER TABLE` crashes the consumer.
- **When it bites:** a source-schema migration lands; downstream pipelines break the next minute as new events start arriving with new keys.
- **How to detect:** the `tracked_tables_schema_history` table captures each schema version. A monitoring query comparing the most recent snapshot's `columns_json` against the previous one surfaces schema diffs before downstream sees them — if the schema-capture cron runs promptly after DDL.
- **Workaround:**
  1. Discipline: `capture_table_schema(..., 'post_ddl_resync')` must run after any DDL on a tracked table. Make it part of the migration workflow.
  2. Downstream contract: consumers tolerate unknown keys, OR consumers block on the first event carrying an unrecognized key and wait for human attention. The pattern does not prescribe which; the project does.
  3. If your downstream absolutely cannot tolerate unknown keys, restrict `to_jsonb(NEW)` to an explicit column projection: `jsonb_build_object('col1', NEW.col1, 'col2', NEW.col2, ...)`. New columns are then invisible to CDC until the trigger body is updated. Trade-off: every source-schema change now requires a trigger update too.

## G8 — Partitioned source tables: PG version-sensitive trigger behavior

**Evidence:** `author_reported` — not mechanically verified. No reproduction harness exists for this pattern yet.

- **What:** On PG 11+, triggers declared on a partitioned parent table fire for inserts into partitions (via `CREATE TRIGGER ... ON parent_table`). On PG 10 and earlier, triggers do NOT propagate from parent to partitions — you must create the trigger on each partition separately.
- **When it bites:** a tracked table that becomes partitioned post-registration (via `pg-partition-unique-pk`, for instance). The trigger on the old non-partitioned table is gone after cutover; the new partitioned table has no trigger unless re-registered.
- **How to detect:** inspect the trigger listing before and after the partitioning cutover. The pattern assumes PG 11+ throughout; if you are on PG 10, you have a different problem.
- **Workaround:** re-register any tracked table that undergoes partitioning. The `register_tracked_table` function's trigger-create path works correctly against partitioned parents on PG 11+.

## G9 — Trigger-function owner's privileges apply to the sink insert, not the application's

**Evidence:** `author_reported` — not mechanically verified. No reproduction harness exists for this pattern yet.

- **What:** The trigger function is `SECURITY DEFINER`. The sink `INSERT` runs as the function owner, not as the application user. Permissions on the sink are evaluated against the owner. If the owner loses INSERT on the sink (role revocation, sink schema change), every tracked write fails per G5.
- **How to detect:**
  ```sql
  SELECT has_table_privilege('<trigger_owner_role>', 'public.cdc_events', 'INSERT');
  ```
- **Workaround:** audit `cdc_events` grants; alert if the SECURITY DEFINER owner loses INSERT. Pattern-provided function in `examples/trigger-functions.sql` sets owner to a dedicated `cdc_trigger_owner` role at create time.
