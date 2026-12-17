# pg_lake_sync (M3)

Sync PostgreSQL heap tables to pg_lake Iceberg mirrors (`<table>_duckdb_sync`)
via logical decoding. Modeled on the vendor DuckDB-acceleration doc.

## Status
M1: metadata, `create_sync`, apply worker, `sync_status`.
M2: crash-safe slot advance (advance after apply commit), `pause_sync`, `resume_sync`,
`reset_sync`, `force_sync`, `drop_sync`. Upgrade script 1.0 -> 1.1.
Current version 1.17. Built and run on PostgreSQL 16.15 with pg_lake 3.8 (macOS, moto S3,
pgduck_server) and on PostgreSQL 18.3 (Linux, S3); see `test/runtime_verify_*.sql`.

## Prerequisites
- pg_lake built and installed (see ../pg_lake/docs/building-from-source.md)
- postgresql.conf: `shared_preload_libraries = 'pg_extension_base'`, `wal_level = logical`,
  `max_replication_slots >= 16`, `max_wal_senders >= max_replication_slots + 8`; restart
- `pg_lake_iceberg.default_location_prefix` set, pgduck_server running

## Build
    make PG_CONFIG=/path/to/pg_config && make install
    CREATE EXTENSION pg_lake_sync CASCADE;
    -- or, since 1.15, as in the DuckDB doc (also installs pg_lake_sync):
    CREATE EXTENSION pg_lake CASCADE;

## Use
    SELECT lake_sync.create_sync('public.orders'::regclass);   -- optional 2nd arg: mirror_storage, 'duckdb' (default) or 'iceberg', same storage (see 20)
    SELECT * FROM lake_sync.sync_status;   -- also available as pg_catalog.sync_status (1.12+)

## Known limitations (M1)
1. (fixed in M2) Slot is now advanced in a separate transaction after the apply commit;
   a crash in between replays the batch, which is idempotent. Replayed transactions that are
   already in the mirror are skipped (per transaction since 1.15, see 13).
2. (fixed in 1.14) Tables without a primary key can be synced. `create_sync` sets the replica
   identity when the current one is not enough (DEFAULT if a primary key exists, otherwise FULL,
   on every table of a partition tree). The mirror keeps per-row copy counts, so duplicate rows
   and NULLs are handled. Under REPLICA IDENTITY FULL, unchanged TOAST values come from the old row.
   The key follows the replica identity: the identity index when set, otherwise the primary key.
3. Upsert = DELETE + INSERT per row: many small Iceberg files. Needs batching and compaction.
4. (fixed in 1.14) `create_sync` and `reset_sync` create the slot, then take a SHARE lock on the
   heap and record `pg_current_wal_insert_lsn()` as `last_sync_lsn` before the full copy. Each
   change therefore lands either in the copy or in the slot, never both.
5. (fixed in M3) Automatic routing to the mirror: see "M3: automatic routing" below. Since 1.15
   it also honours the doc's GUCs and handles dropped columns, `char(n)`, non-C text collations and columns stored with another type on the mirror (see the M3 caveats).
6. (fixed in M3) `force_sync` is now a procedure: it commits every round, advances the slot
   between rounds and stops only when the slot itself returns no messages (`peeked = 0`).
   The LSN filter moved from SQL into C, so a lagging slot no longer yields empty batches.
   Since 1.12 `lake_sync.force_sync(heap, max_rounds DEFAULT 1000)` is a function returning
   boolean (`SELECT`); it runs `force_sync_proc` in the task worker. Since 1.13 it raises an
   error when `max_rounds` is reached before all changes are confirmed applied.
7. `reset_sync` runs in a short-lived task worker (since 1.7); its NOTICEs reach the caller since 1.14.
   The task worker (create, reset, force) runs as the calling role. If that role cannot log in
   (NOLOGIN), the worker logs in as the session user, or else the authenticated user, and then
   runs `SET ROLE` to the calling role. Before this fix, the task failed with
   `role ... is not permitted to log in`. pg_hba must allow the login role over the local socket.
   On PostgreSQL 16, pg_lake's attached workers still refuse a NOLOGIN current role, so mirror
   writes fail there. This is a pg_lake limit; PostgreSQL 17 and later are not affected.
   See `test/runtime_verify_drop_owned.sql`.
8. (1.14) `rebuild_sync_tables(storage)` is asynchronous, as in the DuckDB doc: each mirror is set to
   INITIALIZING, queued in `lake_sync.pending_resets`, and the sync worker is woken; the call returns
   `rows_imported = 0` and `ok: invalidated, bgworker signaled`. The worker rebuilds the mirror with the
   reset task. `force_sync` on a table with a queued rebuild runs that rebuild first.
9. (fixed in 1.14) Apply matches change columns by name from pgoutput's Relation message. Before
   this fix it matched by position, and pgoutput leaves out generated and dropped columns, so
   columns shifted. Stored generated columns are now computed on the mirror. Changes decoded
   before `ADD COLUMN ... DEFAULT` take the heap's fast default instead of NULL. A heap column
   missing on the mirror (the mirror was altered directly) now puts the table in ERROR instead
   of writing NULLs. Restore the column and run `resume_sync`, which retries the batch, or run
   `reset_sync`. See `test/runtime_verify_column_mapping.sql`.
10. (fixed in 1.14) When an apply batch failed, the sync worker released the table's session
   advisory lock twice and logged `WARNING: you don't own a lock of type ExclusiveLock`. The
   cause was a `continue` inside `PG_CATCH`, which only leaves the `do { } while (0)` of
   `PG_TRY`. The lock is now released exactly once, before the table is marked ERROR.
11. (fixed in 1.14) `DROP EXTENSION pg_lake_engine CASCADE`, `DROP EXTENSION pg_lake_sync` and
   `DROP SCHEMA lake_sync CASCADE` also drop the `sql_drop` trigger and the `lake_sync`
   functions, so replication slots and publications used to be left behind. The utility hook now
   reads the slot and publication names before the drop. If pg_lake_sync no longer exists
   afterwards, it drops the publications in the same transaction and the slots at pre-commit.
   `ROLLBACK` and `ROLLBACK TO SAVEPOINT` keep both. `PREPARE TRANSACTION` after such a drop is
   refused. A slot still in use after 5 s is left in place with a WARNING (drop it with
   `pg_drop_replication_slot`). Dropping only pg_lake_sync leaves the `<t>_duckdb_sync` mirrors in
   place; the cascade from pg_lake_engine drops them. See `test/runtime_verify_drop_extension.sql`
   (destructive: run it only in a scratch database). `DROP OWNED` takes the same path; see
   `test/runtime_verify_drop_owned.sql`. A pool member records the shared slot as its own slot, so
   before the fix a busy shared slot was waited for twice (10 s, two WARNINGs). Each name is now
   noted once. See `test/runtime_verify_slot_busy_drop.sql`.
12. (1.15) Shared replication slot pool, as in the DuckDB doc. Each database has one slot and one
   publication, `sync_pool_slot_<dboid>_0` / `sync_pool_pub_<dboid>_0` (`publish_via_partition_root`),
   recorded in `lake_sync.slot_pool`. `create_sync` adds the table to the shared publication.
   - Each round, the sync worker reads the shared slot once and routes every change to its table.
   - Each ACTIVE table is applied in its own transaction. Changes go to `lake_sync.change_spool`
     instead when the table is PAUSED, ERROR or INITIALIZING, when `force_sync` or `reset_sync`
     currently owns it, or when its apply fails. They are replayed first when the table is next applied.
   - The slot is advanced only after the round is recorded in `slot_pool.consumed_lsn`.
   - Tables synced before 1.15 keep their own slot after `ALTER EXTENSION pg_lake_sync UPDATE`.
     `reset_sync` moves such a table to the shared slot and drops its old slot and publication.
   - `drop_sync` and `DROP TABLE` only remove the table from the shared publication. Uninstalling
     drops the shared slot and publication.
   - Only one pool slot (`_0`) per database is used.

   See `test/runtime_verify_slot_pool.sql` and `test/runtime_verify_pool_upgrade.sql`.
13. (fixed in 1.15) Already-applied changes are skipped per transaction: a transaction is skipped
   when its commit record starts below `last_sync_lsn`. Before, each change was compared with
   `last_sync_lsn`. The first change of a transaction can start exactly where the previous commit
   ended, so that row could be lost.
14. (1.15) DuckDB column-store tables, as in the DuckDB doc: `CREATE TABLE ... USING duckdb` and
   `CREATE TABLE ... USING duckdb AS SELECT`. The utility hook rewrites the access method to
   `iceberg` before pg_lake_table's hook sees the statement. The table is therefore a pg_lake
   Iceberg table (relkind 'f') with full query pushdown. A plain `CREATE TABLE` stays heap.
   Limits that come from pg_lake_table, not this extension:
   - TEMP and UNLOGGED are rejected.
   - `ALTER COLUMN ... TYPE` accepts only the Iceberg type promotions (int2 -> int4 -> int8,
     float4 -> float8, numeric(P,S) -> numeric(P',S) with P' > P). Other changes are rejected.
   - Before 1.18 unbounded `numeric` (including CTAS expression columns) was stored as double
     precision. Since 1.18 it is created as `numeric(38,9)`. See 20.
   - Before 1.17 a correlated-subquery UPDATE ran instead of raising `require full query
     pushdown`. See 19.
   - Before 1.18 `char(n)` values were stored blank-padded, and DuckDB treats them as plain
     VARCHAR: pushed-down `WHERE c = 'xy'` matched no rows, and `c::text` kept the padding
     (`rtrim(c)` compared correctly). The filter is pushed into the Parquet scan even with
     `enable_full_query_pushdown = off`. Since 1.18 `char(n)` is created as `varchar(n)`. See 20.
     With `lake_sync.column_store_char_as_varchar = off`, and for tables created before 1.18,
     the old behaviour remains.

   See `test/runtime_verify_using_duckdb.sql`.
15. (1.15) The doc's settings that pg_lake does not define are defined by pg_lake_sync, and each one takes effect:
   - `pg_lake_table.enable_heap_query_pushdown` (user, on): when off, synced tables are not routed.
   - `pg_lake_table.enable_heap_filter_pushdown` (user, on): when off, queries with a WHERE clause
     stay on the heap.
   - `pg_lake.enabled` (sighup, on): when off, there is no routing and the sync worker does not apply.
   - `pg_lake_engine.duckdb_replication` (sighup, on): when off, the sync worker does not apply.
     Changes wait in the slot and catch up when it is set back on. `force_sync` still applies.
   - `pg_lake_engine.enable_duckdb_features` (postmaster, on): when off, the server forces
     `pg_lake_table.enable_full_query_pushdown` off at startup, so routed and USING duckdb
     queries fall back to `Foreign Scan`.

   `pg_lake_table.*` is a reserved prefix. Reservation only blocks undefined placeholders, so
   pg_lake_sync can define these. A future pg_lake_table that defines the same names would
   conflict. See `test/runtime_verify_gucs.sql`. The restart-only setting is checked by
   `test/runtime_verify_enable_duckdb_features.sql`, which runs in three phases with a restart between them.
16. (1.15) `CREATE EXTENSION pg_lake CASCADE` also installs pg_lake_sync in the same transaction
   (`NOTICE: installing required extension "pg_lake_sync"`). A plain `CREATE EXTENSION pg_lake`
   without CASCADE does not, so a pg_dump restore is unaffected. `DROP EXTENSION pg_lake_engine
   CASCADE` then drops pg_lake_sync too. `lake.version()` is compiled into pg_lake from `git
   describe` / `git rev-parse`: a build from a git checkout returns `<branch> (<commit>)`, e.g.
   `main (a573f203)` on the PG 18.3 test server. A build from a source tree without `.git`
   returns ` ()`. See `test/runtime_verify_create_extension_cascade.sql`.
17. (fixed in 1.16) PostgreSQL 18 refuses UPDATE and DELETE on a table whose replica identity
   contains a stored generated column that its publications do not publish (`Replica identity
   must not contain unpublished generated columns`). `create_sync` sets REPLICA IDENTITY FULL on
   tables without a primary key, so on PostgreSQL 18 such a table with a STORED generated column
   could no longer be updated or deleted from once it was synced.
   - On PostgreSQL 18 and later the shared publication is created with
     `publish_generated_columns = stored`.
   - `ALTER EXTENSION pg_lake_sync UPDATE TO '1.16'` sets it on the extension's existing
     publications: the shared ones and the per-table ones of tables synced before 1.15. A
     publication the upgrading role cannot alter is left as it is, with a WARNING.
   - Apply ignores the generated columns it receives and still computes them from the heap's
     expression. Older servers are unchanged.

   See `test/runtime_verify_gencols_upgrade.sql` (1.15 -> 1.16 upgrade, `create_sync` restoring
   the option, and changes decoded before RENAME COLUMN on tables with stored generated columns;
   run it in an empty scratch database) and `test/runtime_verify_column_mapping.sql` (no PK +
   stored generated column).
18. Monitoring and WAL visibility.
   - The sync worker is started by pg_extension_base, so its `pg_stat_activity.backend_type` is
     `pg base extension worker`, not `background worker`. A count of
     `backend_type = 'background worker'` returns 0 while the worker runs. Find the worker with
     `application_name = 'pg_lake_sync worker'` (one row per database with pg_lake_sync).
   - The worker's rounds and `lake_sync.apply_changes` read only WAL that is already flushed
     (`pg_current_wal_flush_lsn()`). With `synchronous_commit = off`, a change committed a
     moment ago is picked up once the walwriter flushes it. `force_sync` (`apply_changes_ex`)
     flushes the WAL first, so it sees every change committed before the call.
19. (1.17) UPDATE and DELETE on a column-store table require full query pushdown, as in the
   DuckDB doc (Q3).
   - Every table created with `CREATE TABLE ... USING duckdb` or `USING duckdb AS SELECT` is
     listed in `lake_sync.column_store_tables`, which PUBLIC can read.
   - The planner hook rejects an UPDATE or DELETE on a listed table when part of it cannot run
     in DuckDB. That covers a heap table (for example in a correlated subquery or an
     `IN (SELECT ...)`), a function or operator DuckDB does not have (such as a PL/pgSQL
     function), and a data-modifying statement in WITH:

         UPDATE sales_cs SET v = (SELECT h.v FROM sales_heap h WHERE h.id = sales_cs.id);
         ERROR:  UPDATE and DELETE on column-store table "sales_cs" require full query pushdown

     The DETAIL names the objects that cannot be pushed down, and the HINT suggests a separate
     statement, lake tables only, or a heap target.
   - These are allowed: parameters, constants, `now()`, and other pg_lake tables in `FROM`.
   - These are not checked: `USING iceberg` tables, heap tables and sync mirrors. The check does
     not depend on `lake_sync.auto_routing_enabled`.
   - Some tables are not listed and keep pg_lake's behaviour: tables created before
     `ALTER EXTENSION pg_lake_sync UPDATE TO '1.17'`, and tables created by the 1.17 library
     on an older schema.
   - The upgrade also fixes DROP TABLE for roles that are not superusers. Since 1.9 it failed in
     every database with pg_lake_sync, with `permission denied for table pending_creates`.
     `lake_sync.on_sql_drop()` is now SECURITY DEFINER.
   - To create `USING duckdb` tables, a role that is not a superuser needs
     `USAGE ON FOREIGN SERVER pg_lake_iceberg` and membership in `lake_write`. Without them
     pg_lake reports `permission denied to write to URL`.
   - On Linux the library now also links pg_lake_table, for `CollectNotShippableObjects`.

   See `test/runtime_verify_using_duckdb.sql` (sections 9 and 10) and
   `test/runtime_verify_column_store_upgrade.sql` (1.16 -> 1.17, run it in an empty scratch
   database).
20. (1.18) Column types of column-store tables, and registering older column-store tables.
   - Unbounded `numeric` columns of `USING duckdb` tables are created as `numeric(P,S)` instead
     of double precision. This covers explicit columns, `LIKE`, CTAS expression columns (such as
     `n * 2`) and `ALTER TABLE ... ADD COLUMN`. P and S are
     `pg_lake_table.unbounded_numeric_default_precision` and `_scale` (38 and 9 by default).
     Extra fractional digits are rounded; a value with more than P - S integer digits is rejected
     with `numeric field overflow`. A NOTICE names each changed column.
     `lake_sync.column_store_exact_numeric` (user, default on) set to off keeps double precision.
   - `char(n)`, including bare `char` (char(1)), is created as `varchar(n)`, with a NOTICE.
     Pushed-down `WHERE c = 'xy'` then matches like on a heap table, and `c::text` has no
     padding. CTAS drops the trailing blanks of the inserted values (the usual char-to-varchar
     cast). `lake_sync.column_store_char_as_varchar` (user, default on) set to off keeps `char(n)`.
   - Arrays of both change the same way. Domains are not changed. `USING iceberg` tables, sync
     mirrors and existing columns keep their types. The change is made by the library, so it
     applies as soon as the 1.18 library is loaded, also on an older schema.
   - How: pg_lake turns `CREATE TABLE ... USING iceberg` (with `LIKE` expanded) and the CTAS
     column list into `CREATE FOREIGN TABLE ... SERVER pg_lake_iceberg` and runs its utility
     handlers again. pg_lake_sync registers a handler of its own; it is registered last, so it
     runs first and changes the column types of the table being created with `USING duckdb`
     before pg_lake converts unbounded numerics to double. The mark is cleared at the end of the
     statement and at (sub)transaction abort.
   - `lake_sync.register_column_store(regclass)` lists an existing pg_lake Iceberg table in
     `lake_sync.column_store_tables`, so 19 applies to it. Use it for `USING duckdb` tables
     created before 1.17, which cannot be told apart from `USING iceberg` tables.
     `lake_sync.unregister_column_store(regclass)` removes a table from the list. Both:
     - return false when nothing changed (already listed / not listed);
     - take effect in every session at once (relcache invalidation, no TTL);
     - reject heap tables and sync mirrors;
     - are not granted to PUBLIC (superusers; `GRANT EXECUTE` to delegate).
   - `create_sync`'s optional `mirror_storage` accepts `'duckdb'` (default) and `'iceberg'`.
     They mean the same storage: the mirror is always a pg_lake Iceberg table, and the value is
     only recorded in `sync_tables.mirror_storage_type`.

   See `test/runtime_verify_using_duckdb.sql` (sections 2b, 2c and 4) and
   `test/runtime_verify_column_store_118.sql` (1.17 -> 1.18, registration in this and another
   session, ADD COLUMN, mirrors unchanged; run it in an empty scratch database with
   `-v psql_bin=/path/to/psql`).

## M2 API
    SELECT lake_sync.pause_sync('public.orders');
    SELECT lake_sync.resume_sync('public.orders');
    SELECT lake_sync.force_sync('public.orders');
    SELECT lake_sync.reset_sync('public.orders');
    SELECT lake_sync.drop_sync('public.orders');


## M3: automatic routing
    SET lake_sync.auto_routing_enabled = on;   -- default off
    SET lake_sync.routing_debug = on;          -- DEBUG1 per decision (SET client_min_messages = debug1)
    SET lake_sync.max_lag_seconds = 30;
    SET lake_sync.route_cache_ttl_ms = 1000;

A planner hook swaps the heap table for its Iceberg mirror in read-only SELECTs when every
synced table in the query has an ACTIVE mirror within `max_lag_seconds`; pg_lake then pushes
the query down. All-or-nothing per query. Not routed: writes, FOR UPDATE/SHARE, tables written
by the current transaction, non-ACTIVE or lagging mirrors. Requires the library in
`shared_preload_libraries` to take effect for every session.

M3 caveats (routing rules and routing_debug output verified on PG 16.15; the caveats below are not all tested):
1. A query that mixes synced and unsynced heap tables is not routed at all.
2. Routing is by table oid; views are expanded before the hook, so they route too.
3. Results are eventually consistent (lag up to `max_lag_seconds`).
4. Read-your-writes only covers statements seen by this backend's planner in the same
   transaction; writes done inside functions are not tracked.
5. The hook does an SPI lookup per table, cached per backend for `route_cache_ttl_ms`.
6. (fixed in 1.15) A heap table that had a column dropped before `create_sync` numbers its
   columns differently from its mirror. Routing such a table used to crash the backend
   (signal 11 in the planner). The router now renumbers the query's columns by name before it
   swaps the relation. The query stays on the heap in these cases:
   - a heap column is missing on the mirror;
   - the query has a whole-row reference;
   - the table has column aliases;
   - the query uses an explicit `JOIN ... ON`.

   See `test/runtime_verify_routing_dropped_column.sql`.
7. (1.15) A query stays on the heap when it references a `char(n)` column of a synced table.
   This covers a domain over `char(n)`, `char(n)[]`, `SELECT *` and whole-row references.
   Pushed down to DuckDB, such a query loses PostgreSQL's trailing-space rules: before this
   check, a routed `WHERE c = 'xy'` returned 0 rows instead of 1. Queries that use only other
   columns, such as `count(*)` or filters on non-char columns, are still routed. See
   `test/runtime_verify_routing_bpchar.sql`.
8. (1.15) DuckDB compares and sorts text bytewise, like `COLLATE "C"`. A statement stays on the
   heap when it uses a non-C collation for something whose result depends on ordering:
   `<`, `<=`, `>`, `>=`, BETWEEN, ORDER BY (including window and in-aggregate ORDER BY),
   `min`/`max`, GREATEST/LEAST, row comparisons, `ILIKE` and `~*`. It also stays on the heap when
   it uses a nondeterministic collation at all. The check covers the whole statement, including
   subqueries and CTEs. Equality, `IN`, `<>`, GROUP BY and explicit `COLLATE "C"` are still
   routed. Before this check, a routed `ORDER BY t` under `zh_CN.UTF-8` returned bytewise
   order, and `t < 'b'` returned extra rows.
9. (1.15) A query stays on the heap when it references a column whose mirror type differs from
   its heap type. pg_lake stores unbounded `numeric`, and `numeric(p,s)` with a large `p`, as
   double precision, so routed reads returned rounded values. `varchar` vs `text` and similar
   binary-compatible pairs are still routed.

   See `test/runtime_verify_routing_collation_numeric.sql` for 8 and 9.

Incremental apply keeps type modifiers (1.15): the casts in the generated apply SQL now
include `atttypmod`. Before, a `char(5)` value applied incrementally was cut to one
character, and a later DELETE by that key missed the row. See
`test/runtime_verify_typmod_incremental.sql`.
