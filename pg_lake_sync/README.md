# pg_lake_sync (M3)

Sync PostgreSQL heap tables to pg_lake Iceberg mirrors (`<table>_duckdb_sync`)
via logical decoding. Modeled on the vendor DuckDB-acceleration doc.

## Status
M1: metadata, `create_sync`, apply worker, `sync_status`.
M2: crash-safe slot advance (advance after apply commit), `pause_sync`, `resume_sync`,
`reset_sync`, `force_sync`, `drop_sync`. Upgrade script 1.0 -> 1.1.
**Not compiled or run yet.** Authored without PG dev headers; expect build fixes.

## Prerequisites
- pg_lake built and installed (see ../pg_lake/docs/building-from-source.md)
- postgresql.conf: `shared_preload_libraries = 'pg_extension_base'`, `wal_level = logical`,
  `max_replication_slots >= 16`, `max_wal_senders >= max_replication_slots + 8`; restart
- `pg_lake_iceberg.default_location_prefix` set, pgduck_server running

## Build
    make PG_CONFIG=/path/to/pg_config && make install
    CREATE EXTENSION pg_lake_sync CASCADE;

## Use
    CALL lake_sync.create_sync('public.orders'::regclass);
    SELECT * FROM lake_sync.sync_status;   -- also available as pg_catalog.sync_status (1.12+)

## Known limitations (M1)
1. (fixed in M2) Slot is now advanced in a separate transaction after the apply commit;
   a crash in between replays the batch, which is idempotent. Replayed changes at or
   before `last_sync_lsn` are filtered out.
2. Requires a primary key; UPDATEs of unchanged TOAST columns need REPLICA IDENTITY FULL.
3. Upsert = DELETE + INSERT per row: many small Iceberg files. Needs batching and compaction.
4. `create_sync` initial copy is not atomic with slot creation under heavy concurrent writes;
   overlap is made idempotent by the upsert.
5. No auto routing yet (M3).
6. (fixed in M3) `force_sync` is now a procedure: it commits every round, advances the slot
   between rounds and stops only when the slot itself returns no messages (`peeked = 0`).
   The LSN filter moved from SQL into C, so a lagging slot no longer yields empty batches.
   Use `CALL lake_sync.force_sync(...)`, not `SELECT`.
7. `reset_sync` still runs in the caller's transaction; large tables hold it open.

## M2 API
    SELECT lake_sync.pause_sync('public.orders');
    SELECT lake_sync.resume_sync('public.orders');
    CALL lake_sync.force_sync('public.orders');
    CALL lake_sync.reset_sync('public.orders');
    SELECT lake_sync.drop_sync('public.orders');


## M3: automatic routing
    SET lake_sync.auto_routing_enabled = on;   -- default off
    SET lake_sync.routing_debug = on;          -- NOTICE per decision
    SET lake_sync.max_lag_seconds = 30;
    SET lake_sync.route_cache_ttl_ms = 1000;

A planner hook swaps the heap table for its Iceberg mirror in read-only SELECTs when every
synced table in the query has an ACTIVE mirror within `max_lag_seconds`; pg_lake then pushes
the query down. All-or-nothing per query. Not routed: writes, FOR UPDATE/SHARE, tables written
by the current transaction, non-ACTIVE or lagging mirrors. Requires the library in
`shared_preload_libraries` to take effect for every session.

M3 caveats (all untested, not compiled):
1. A query that mixes synced and unsynced heap tables is not routed at all.
2. Routing is by table oid; views are expanded before the hook, so they route too.
3. Results are eventually consistent (lag up to `max_lag_seconds`).
4. Read-your-writes only covers statements seen by this backend's planner in the same
   transaction; writes done inside functions are not tracked.
5. The hook does an SPI lookup per table, cached per backend for `route_cache_ttl_ms`.
