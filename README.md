# pg-cdc-triggers

**Capture row-level changes in a PostgreSQL schema via AFTER INSERT/UPDATE/DELETE triggers that emit JSON events to a configurable sink table.**

This is a **Layer 1 — Capture** pattern from the system-patterns community of repositories. See [github.com/tweldy/system-patterns](https://github.com/tweldy/system-patterns) for the methodology framework (`PAPER.md`, `PRINCIPLES.md`) and the pattern catalog (`patterns/INDEX.md`).

## Problem shape — exit here if this isn't yours

- You have a PostgreSQL database where several tables are updated by application code and you need a change-data-capture (CDC) stream of those changes for downstream consumption (analytics, archival, replication to another system).
- You want the capture to live in Postgres itself (not external agents reading the WAL), because triggers are low-operational-complexity and work on all Postgres editions including managed-service tiers that don't expose WAL.
- You can tolerate the trigger's in-transaction cost (the application write transaction becomes slightly longer because the trigger fires inside it).

If your sink needs to be a different place (Kafka, S3, external system), this pattern produces events into a Postgres table; a separate ingest pattern moves them from there.

## When to use

- "I am about to add CDC capture to a PostgreSQL schema and I want the capture layer to live in Postgres."
- "I need to emit per-row change events (insert / update / delete / baseline) in a structured JSON format."
- "I want the trigger definitions generated from a metadata table, not hand-written per source table."
- "I want schema changes on tracked tables to flow through automatically without hand-editing trigger code."

## When NOT to use

- The source database does not allow user-defined triggers. Use a different capture pattern (WAL-based CDC, external agent).
- Your write volume is high enough that in-transaction trigger cost is unacceptable. Use WAL-based CDC (logical decoding).
- You need millisecond-level event latency with ordering guarantees across tables. Trigger-based CDC gives you per-table order; cross-table ordering requires additional work.
- Your sink table and your source tables must have no shared transactional fate. Triggers share the source transaction; if the trigger write fails, the source write rolls back.

## Composition

- With **[pg-partition-unique-pk](https://github.com/tweldy/pg-partition-unique-pk)** (Layer 0): use when the CDC sink table itself needs partitioning for cheap retention. The sink table becomes a range-partitioned-by-date table; old partitions are dropped after downstream has confirmed extract.
- With **[pg-partition-mgmt](https://github.com/tweldy/pg-partition-mgmt)** (Layer 0): use when the CDC sink is itself multi-tenant and each tenant should land in their own partition.
- With a future **`events-to-iceberg`** pattern (Layer 2): drain the CDC sink to durable Iceberg storage.

The sibling SQL Server pattern **`sqlserver-cdc-triggers`** (planned) exists for the same shape on SQL Server; cross-engine portability of CDC-via-triggers is testable against both patterns.

## Status

**Initial draft — content complete, not yet reproduced.** `PATTERN.md`, `pattern.json`, `gotchas.md`, `portability.md`, `references.md` and `examples/` are all present in this repo. `pattern.json` is authoritative for machine-readable status (P19): it carries `"status": "initial-draft"` and `"evidence_status": "author_reported"`.

What that means for you as a consumer: the shape is a cleanroom extraction of a production CDC implementation the author has run, but the files published here have not been re-executed end-to-end against a clean PostgreSQL instance. Nothing in this repo is measured. Treat every claim as author-reported until `evidence_status` says otherwise, and run the verification steps in `PATTERN.md` in your own environment before relying on it.

Content draws from:
- The author's PostgreSQL CDC implementation at work (not reproduced in this repo; the pattern is a cleanroom extraction).
- A SQL Server implementation of the same shape the author built in a prior role — where many of the trigger-shape decisions (threshold with capture-marker on bulk operations; row-level vs statement-level emission; metadata-driven table registration; schema-snapshot history as a diff-reconstruction mechanism) were worked out. That implementation is not public and is not citable; it is recorded here as the author's recollection, which is why every claim derived from it carries `evidence_status: author_reported`.

## Contributing

- See [github.com/tweldy/system-patterns/blob/main/CONTRIBUTING.md](https://github.com/tweldy/system-patterns/blob/main/CONTRIBUTING.md) for methodology.
- Reviews of this pattern land in this repo's `reviews/` directory (once established). Cross-cutting methodology reviews live in system-patterns.

## License

CC0 1.0 Universal. See `LICENSE`.
