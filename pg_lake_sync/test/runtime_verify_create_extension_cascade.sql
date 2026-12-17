-- Runtime verification of CREATE EXTENSION pg_lake CASCADE installing pg_lake_sync
-- (DuckDB 加速功能.md: 创建插件 / 删除插件).
-- Run in an EMPTY database (no pg_lake extensions yet) on a server that preloads
-- pg_lake_sync through pg_extension_base, as superuser:
--   createdb pls_cascade && psql -X -d pls_cascade -f test/runtime_verify_create_extension_cascade.sql
-- Every "ok" column must be true.
\set ON_ERROR_STOP 1
\pset pager off

CREATE FUNCTION pg_temp.lake_exts() RETURNS text LANGUAGE sql AS $$
  SELECT coalesce(string_agg(extname, ',' ORDER BY extname), '')
    FROM pg_extension WHERE extname LIKE 'pg_lake%'
$$;

\echo '=== 0. starting from an empty database'
SELECT pg_temp.lake_exts() = '' AS ok_empty;

\echo '=== 1. a rolled-back CREATE EXTENSION pg_lake CASCADE leaves nothing behind'
BEGIN;
CREATE EXTENSION pg_lake CASCADE;
SELECT count(*) = 1 AS ok_sync_inside_tx FROM pg_extension WHERE extname = 'pg_lake_sync';
ROLLBACK;
SELECT pg_temp.lake_exts() = '' AS ok_rollback_clean;

\echo '=== 2. CREATE EXTENSION pg_lake CASCADE installs pg_lake_sync too'
CREATE EXTENSION pg_lake CASCADE;
SELECT pg_temp.lake_exts() =
       'pg_lake,pg_lake_copy,pg_lake_engine,pg_lake_iceberg,pg_lake_sync,pg_lake_table' AS ok_cascade_set,
       (SELECT extversion FROM pg_extension WHERE extname = 'pg_lake_sync') =
       (SELECT default_version FROM pg_available_extensions WHERE name = 'pg_lake_sync') AS ok_sync_default_version;

\echo '=== 3. the documented sync-table entry points work right after the cascade install'
CREATE TABLE cx_t (id int PRIMARY KEY, v text) USING sync;
INSERT INTO cx_t SELECT g, 'v' || g FROM generate_series(1, 20) g;
CREATE FUNCTION pg_temp.wait_mirror(secs int DEFAULT 60) RETURNS boolean LANGUAGE plpgsql AS $$
BEGIN
  FOR i IN 1 .. secs * 2 LOOP
    -- poll the catalog table: each query in this volatile function takes a fresh
    -- snapshot, while to_regclass() can keep a stale negative syscache entry here
    -- (no lock is taken, so invalidation messages are not processed)
    IF EXISTS (SELECT 1 FROM lake_sync.sync_tables
                WHERE heap_table_oid = 'cx_t'::regclass AND sync_state = 'ACTIVE') THEN
      RETURN true;
    END IF;
    PERFORM pg_sleep(0.5);
  END LOOP;
  RETURN false;
END $$;
SELECT pg_temp.wait_mirror() AS ok_mirror_created;
SELECT lake_sync.force_sync('cx_t'::regclass) AS ok_force_sync;
SELECT (SELECT count(*) FROM cx_t) = (SELECT count(*) FROM cx_t_duckdb_sync) AS ok_mirror_rows;
SELECT lake_sync.drop_sync('cx_t'::regclass);
DROP TABLE cx_t;

\echo '=== 4. DROP EXTENSION pg_lake_engine CASCADE takes pg_lake_sync with it and cleans up slots/publications'
DROP EXTENSION pg_lake_engine CASCADE;
SELECT pg_temp.lake_exts() = '' AS ok_drop_all_lake_exts,
       (SELECT count(*) FROM pg_replication_slots WHERE database = current_database()) = 0 AS ok_no_slots,
       (SELECT count(*) FROM pg_publication) = 0 AS ok_no_publications;

\echo '=== 5. without CASCADE (dependencies already present) pg_lake_sync is not added'
CREATE EXTENSION pg_lake_copy CASCADE;
CREATE EXTENSION pg_lake;
SELECT count(*) = 0 AS ok_no_sync_without_cascade FROM pg_extension WHERE extname = 'pg_lake_sync';
DROP EXTENSION pg_lake;

\echo '=== 6. pg_lake_sync already installed: CREATE EXTENSION pg_lake CASCADE is a no-op for it'
CREATE EXTENSION pg_lake_sync;
CREATE EXTENSION pg_lake CASCADE;
SELECT count(*) = 1 AS ok_single_sync FROM pg_extension WHERE extname = 'pg_lake_sync';

DROP EXTENSION pg_lake_engine CASCADE;
\echo '=== done'
