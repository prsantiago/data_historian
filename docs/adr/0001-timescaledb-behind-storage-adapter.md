---
status: accepted
---

# Use TimescaleDB behind a strict storage adapter trait

We will store time-series Samples and Tag/Asset metadata in TimescaleDB (PostgreSQL) for the MVP, accessed exclusively through a Rust storage adapter trait (`TimeSeriesStore` and `MetadataStore`) rather than leaking PostgreSQL-specific SQL into business logic or API handlers.

## Considered Options

- **GreptimeDB + SQLite:** 100% Apache 2.0, Rust-native, single binary with native Parquet storage, but younger ecosystem with higher MVP risk and no built-in OLTP metadata store.
- **QuestDB / ClickHouse:** High raw ingestion or analytical scan speed, but requires a separate metadata database and more manual OT query glue.
- **Custom file-based archive engine:** Zero external DB dependencies (like Canary HDB / AVEVA PI), but unacceptable engineering cost before validating the OT bridge.

## Consequences

- TimescaleDB gives the MVP rock-solid stability, mixed data types, out-of-order backfill, and single-database simplicity while we focus on learning OT edge cases.
- Because TimescaleDB's compression and retention features fall under the Timescale License (TSL) rather than Apache 2.0, keeping the storage adapter boundary clean is mandatory so we can swap to GreptimeDB (or another Apache 2.0 engine) later by implementing one new adapter module without rewriting the Historian Server.
