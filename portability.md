# Portability — pg-cdc-triggers

Portability claims are scoped per the A03 dimensions-of-portability taxonomy (parent `system-patterns`, principle P25):

- `deployment_portability`: same technology on alternative infrastructure.
- `technology_portability`: replace implementation technology while preserving externally visible behavior.
- `architectural_portability`: replace the surrounding ecosystem of interacting services while preserving required capabilities.

## Stacks drafted against

### PostgreSQL 16.x (not pinned to a specific managed service)

- **Dimension exercised:** none proven. The pattern was drafted against the author's PG 16.x environment; the published files have not been re-executed end-to-end against any PG instance.
- **Evidence status:** `author_reported`. Promote to `reproduced_locally` only after the published files produce a working CDC setup against a fresh PostgreSQL instance.

### Not yet demonstrated (deployment portability hypothesis)

The pattern is nominally portable along the `deployment_portability` dimension to:

- PostgreSQL 11.x, 12.x, 13.x, 14.x, 15.x — all support the required features (`CREATE TRIGGER` on partitioned parents from PG 11+, `to_jsonb()` from PG 9.5+, `SECURITY DEFINER` since always, `jsonb_build_object` since PG 9.5+).
- PostgreSQL 17.x — minor conveniences; no breaking changes expected.
- Managed services: AWS RDS, Aurora PostgreSQL, Google Cloud SQL, Azure Database for PostgreSQL. All expected to work.
- Self-hosted / bare-metal PostgreSQL 11+. Expected to work.

**None of the above have been empirically verified.** The deployment-portability claim is a hypothesis.

**PostgreSQL < 11 is out of scope** — triggers on partitioned parent tables do not propagate to partitions on PG 10. The pattern assumes PG 11+ throughout.

## Technology portability: NOT CLAIMED for the pattern as published

The pattern relies on PostgreSQL-specific mechanisms:

- `AFTER INSERT OR UPDATE OR DELETE FOR EACH ROW` trigger syntax and timing.
- PL/pgSQL trigger function language and `TG_OP` / `TG_TABLE_SCHEMA` / `TG_TABLE_NAME` / `TG_ARGV` context variables.
- `NEW` and `OLD` row references.
- `to_jsonb()` and `jsonb_build_object()` type coercion.
- `SECURITY DEFINER` function semantics.
- `pg_constraint` catalog lookup for PK discovery.
- `session_replication_role` and `ENABLE ALWAYS TRIGGER` for replica-role control.

Non-Postgres engines implement each of these differently. The **shape** of trigger-based CDC with JSON payload + metadata-driven registration is portable in principle; a sibling [`sqlserver-cdc-triggers`](https://github.com/tweldy/pg-partition-unique-pk) pattern (planned, not yet published) would exercise this shape-portability claim empirically on SQL Server. Until that sibling exists, technology portability is a hypothesis.

## Architectural portability

The pattern's external interface is:

1. A `tracked_tables` config table that external systems can read/write.
2. A `cdc_events` sink table that downstream consumers read.
3. A `tracked_tables_schema_history` table that downstream consumers join to.

Any surrounding ecosystem (what calls `register_tracked_table`, what drains `cdc_events`, what alerts on schema snapshots) is pluggable. Downstream can be Kafka Connect, an Airflow DAG, a custom Python drainer, a `pg_notify` / `LISTEN` consumer, a materialized-view refresh — the sink table does not constrain the choice.

This degree of architectural portability is shape-level, not formally demonstrated. The future [`events-to-iceberg`](https://github.com/tweldy/pg-partition-unique-pk) pattern is the first downstream consumer this repo will publish; that pattern's pluggability demonstrates architectural portability once it exists.

## Portability proof requirement

**Deployment portability** is considered demonstrated after end-to-end reproduction on at least two distinct infrastructure variants, with the reproduction procedure documented:

1. PostgreSQL 16.x on AWS RDS (the drafting environment — re-run from published files needed to count).
2. PostgreSQL 16.x self-hosted OR on a different managed service.
3. PostgreSQL 14.x or 15.x on any infrastructure.

Community contribution for any of the above moves the claim from "nominally portable" to "demonstrated portable on N stacks."

## Known non-portability

- **PostgreSQL < 11:** triggers on partitioned parents don't propagate. See G8.
- **Non-Postgres engines** (MySQL, SQL Server, Oracle, CockroachDB, etc.): different trigger semantics, different JSON-type handling, different privilege models. See the planned `sqlserver-cdc-triggers` for the SQL Server shape.
- **Managed services that forbid custom trigger functions or SECURITY DEFINER** (none of the major ones do, but some restricted environments might). Verify SECURITY DEFINER is available before adopting.

## Reproduction procedure

When testing against a new stack:

1. Create a test database on the target stack.
2. Apply `examples/ddl.sql` to create the sink and metadata tables.
3. Apply `examples/trigger-functions.sql` with the correct SECURITY DEFINER owner for your environment.
4. Create a test source table with a PK.
5. Run `register_tracked_table('schema', 'table')`.
6. Run the verification steps from `PATTERN.md` (INSERT, UPDATE, DELETE, baseline scan, schema change, dedup rule).
7. Document the result in a new section of this file.

If any step fails or behaves differently, document the delta.

## Status

Current deployment-portability status: **drafted against 1 stack (PG 16.x), no independent reproduction of the published files, nominally portable across PostgreSQL 11+ infrastructure variants.**

Technology portability: not claimed for this pattern as published. The shape-level claim awaits the sibling `sqlserver-cdc-triggers` pattern.

Architectural portability: shape-level pluggability (any downstream consumer that can read the sink table) is designed in; formal demonstration awaits the first published downstream-consumer pattern.
