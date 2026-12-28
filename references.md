# References — pg-cdc-triggers

External documentation that this pattern depends on or recommends.

## PostgreSQL documentation

- **Trigger procedures (PL/pgSQL)** — https://www.postgresql.org/docs/current/plpgsql-trigger.html
  Canonical reference for `TG_OP`, `TG_TABLE_SCHEMA`, `TG_TABLE_NAME`, `TG_ARGV`, `NEW`, `OLD`, `RETURN` semantics in trigger functions. Load-bearing for everything in `trigger-functions.sql`.
- **CREATE TRIGGER** — https://www.postgresql.org/docs/current/sql-createtrigger.html
  Trigger declaration syntax, timing (BEFORE/AFTER), granularity (FOR EACH ROW vs FOR EACH STATEMENT), replica-role interactions (`ENABLE ALWAYS TRIGGER`).
- **ALTER TABLE — ENABLE/DISABLE TRIGGER** — https://www.postgresql.org/docs/current/sql-altertable.html
  The mechanisms behind gotchas G1 and G2.
- **SECURITY DEFINER functions** — https://www.postgresql.org/docs/current/sql-createfunction.html
  Function privilege semantics. See gotcha G9 and the `cdc_trigger_owner` role doctrine.
- **JSON functions and operators (to_jsonb, jsonb_build_object)** — https://www.postgresql.org/docs/current/functions-json.html
  Type coercion rules that determine the payload shape. See gotcha G3.
- **pg_constraint catalog** — https://www.postgresql.org/docs/current/catalog-pg-constraint.html
  Used by `register_tracked_table` to discover PK columns at registration time.
- **pg_trigger catalog** — https://www.postgresql.org/docs/current/catalog-pg-trigger.html
  The audit query in gotcha G1 and the stale-PK diagnostic in gotcha G6 both read `tgargs` and `tgenabled`.
- **Session replication role** — https://www.postgresql.org/docs/current/runtime-config-client.html#GUC-SESSION-REPLICATION-ROLE
  The three values (`origin`, `replica`, `local`) and their effect on trigger firing. Gotcha G2.
- **Event triggers** — https://www.postgresql.org/docs/current/event-triggers.html
  The DDL event-trigger mechanism considered and deferred in OQ-02.

## Related patterns in this library

Published:

- [`tweldy/pg-partition-unique-pk`](https://github.com/tweldy/pg-partition-unique-pk) — Layer 0. Use to partition the `cdc_events` sink by `created_at` for rolling retention.
- [`tweldy/pg-partition-mgmt`](https://github.com/tweldy/pg-partition-mgmt) — Layer 0. Use if the sink itself must be multi-tenant (one partition per tenant).
- [`tweldy/system-patterns`](https://github.com/tweldy/system-patterns) — methodology framework, pattern catalog, cross-cutting principles.

Planned:

- `sqlserver-cdc-triggers` — the SQL Server analog. Cross-engine portability of the CDC-via-triggers shape is testable once both exist. Will carry the `change_capture_threshold` bulk-marker approach as a first-class feature (see OQ-01).
- `pg-cdc-wal` — WAL-based (logical decoding) PostgreSQL CDC. A different pattern with different trade-offs: no in-transaction cost, no fate-sharing, requires replication-slot management, limited by managed-service WAL access.
- `events-to-iceberg` — Layer 2. Downstream consumer that drains a CDC sink to Apache Iceberg on S3-compatible object storage.

## Reading on the problem class

- **PostgreSQL manual: Logical decoding** — https://www.postgresql.org/docs/current/logicaldecoding.html
  Context for WAL-based CDC; contrasts with this trigger-based approach. (Replaced a
  wiki URL on 2026-12-27 that had 404'd; found by `scripts/check_patterns.py --links`.)
- **Debezium documentation — PostgreSQL connector** — https://debezium.io/documentation/reference/stable/connectors/postgresql.html
  A production-grade WAL-based CDC implementation. Useful for understanding the alternative; this pattern deliberately does not try to replicate Debezium's feature set.
- **wal2json** — https://github.com/eulerto/wal2json
  Logical-decoding output plugin emitting JSON. Comparison point for payload shape.
- **pg_cron** — https://github.com/citusdata/pg_cron
  In-database job scheduler. Can run the schedule-driven `capture_table_schema` call.

## What is NOT referenced here

- Debezium / Kafka Connect configuration specifics. This pattern produces into a Postgres sink; shipping the sink to Kafka is downstream.
- Vendor-specific CDC features (RDS extensions, Aurora-specific CDC). This pattern is PostgreSQL-native.
- Deep internals of PostgreSQL's MVCC and how it interacts with trigger timing. Mentioned only inasmuch as `AFTER FOR EACH ROW` triggers fire post-row-write.
- Row-level security (RLS) as a tenant-isolation mechanism for the sink. RLS and this pattern are compatible; RLS belongs in downstream read-path discussion, not in the capture pattern.
