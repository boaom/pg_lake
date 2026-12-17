-- Runtime verification of the documented GUCs (DuckDB 加速功能.md: 配置参数).
-- Covers the reloadable / session settings:
--   pg_lake_table.enable_heap_query_pushdown   (USERSET)  heap-table routing on/off
--   pg_lake_table.enable_heap_filter_pushdown  (USERSET)  filtered queries stay on heap when off
--   pg_lake.enabled                            (SIGHUP)   no routing and no apply when off
--   pg_lake_engine.duckdb_replication          (SIGHUP)   no apply when off, catches up when on
--   lake_sync.column_store_exact_numeric       (USERSET)  1.18; effect checked by runtime_verify_using_duckdb.sql 2c
--   lake_sync.column_store_char_as_varchar     (USERSET)  1.18; effect checked by runtime_verify_using_duckdb.sql 2b
-- pg_lake_engine.enable_duckdb_features is PGC_POSTMASTER and needs a restart; it is checked
-- by test/runtime_verify_enable_duckdb_features.sql (three phases, restart in between).
-- Uses ALTER SYSTEM + pg_reload_conf(), so run as superuser on a test server:
--   psql -X -d <db> -f test/runtime_verify_gucs.sql
-- Every "ok" column must be true. The script resets every ALTER SYSTEM entry it sets.
\set ON_ERROR_STOP 1
\pset pager off

DROP TABLE IF EXISTS gu_t CASCADE;

CREATE FUNCTION pg_temp.plan(sql text) RETURNS text LANGUAGE plpgsql AS $$
DECLARE r text; acc text := '';
BEGIN
  FOR r IN EXECUTE 'EXPLAIN (COSTS OFF) ' || sql LOOP acc := acc || r || E'\n'; END LOOP;
  RETURN acc;
END $$;

-- wait until the mirror holds n rows
CREATE FUNCTION pg_temp.wait_mirror(n bigint, secs int DEFAULT 60) RETURNS boolean LANGUAGE plpgsql AS $$
DECLARE c bigint;
BEGIN
  FOR i IN 1 .. secs * 2 LOOP
    SELECT count(*) INTO c FROM gu_t_duckdb_sync;
    IF c = n THEN RETURN true; END IF;
    PERFORM pg_sleep(0.5);
  END LOOP;
  RETURN false;
END $$;

\echo '=== 0. all documented settings exist with the documented context'
SELECT count(*) = 9 AS ok_all_present,
       bool_and(CASE name
         WHEN 'pg_lake_engine.enable_duckdb_features'   THEN context = 'postmaster'
         WHEN 'pg_lake_engine.duckdb_replication'       THEN context = 'sighup'
         WHEN 'pg_lake.enabled'                         THEN context = 'sighup'
         ELSE context IN ('user', 'superuser') END) AS ok_contexts
  FROM pg_settings
 WHERE name IN ('pg_lake_engine.enable_duckdb_features', 'pg_lake_engine.duckdb_replication',
                'pg_lake.enabled', 'pg_lake_table.enable_full_query_pushdown',
                'pg_lake_table.enable_heap_query_pushdown', 'pg_lake_table.enable_heap_filter_pushdown',
                'lake_sync.routing_debug', 'lake_sync.column_store_exact_numeric',
                'lake_sync.column_store_char_as_varchar');
SELECT bool_and(context = 'user' AND boot_val = 'on') AS ok_118_gucs_userset_default_on
  FROM pg_settings
 WHERE name IN ('lake_sync.column_store_exact_numeric', 'lake_sync.column_store_char_as_varchar');

CREATE TABLE gu_t (id bigint PRIMARY KEY, v int);
INSERT INTO gu_t SELECT g, g FROM generate_series(1, 100) g;
SELECT lake_sync.create_sync('gu_t'::regclass);
SELECT lake_sync.force_sync('gu_t'::regclass) AS ok_initial_sync;
SET lake_sync.auto_routing_enabled = on;

\echo '=== 1. enable_heap_query_pushdown'
SELECT pg_temp.plan('SELECT count(*) FROM gu_t') LIKE '%Query Pushdown%' AS ok_routed_by_default;
SET pg_lake_table.enable_heap_query_pushdown = off;
SELECT pg_temp.plan('SELECT count(*) FROM gu_t') NOT LIKE '%Query Pushdown%' AS ok_heap_when_off;
RESET pg_lake_table.enable_heap_query_pushdown;

\echo '=== 2. enable_heap_filter_pushdown'
SET pg_lake_table.enable_heap_filter_pushdown = off;
SELECT pg_temp.plan('SELECT count(*) FROM gu_t WHERE v > 10') NOT LIKE '%Query Pushdown%' AS ok_filtered_on_heap,
       pg_temp.plan('SELECT count(*) FROM gu_t') LIKE '%Query Pushdown%' AS ok_unfiltered_routed;
RESET pg_lake_table.enable_heap_filter_pushdown;

\echo '=== 3. pg_lake.enabled = off: no routing, no apply; back on: catches up'
ALTER SYSTEM SET pg_lake.enabled = off;
SELECT pg_reload_conf();
SELECT pg_sleep(2);
SELECT current_setting('pg_lake.enabled') = 'off' AS ok_reloaded_off,
       pg_temp.plan('SELECT count(*) FROM gu_t') NOT LIKE '%Query Pushdown%' AS ok_not_routed;
INSERT INTO gu_t SELECT g, g FROM generate_series(101, 150) g;
SELECT pg_sleep(4);
SELECT (SELECT count(*) FROM gu_t_duckdb_sync) = 100 AS ok_no_apply_while_off;
ALTER SYSTEM RESET pg_lake.enabled;
SELECT pg_reload_conf();
SELECT pg_temp.wait_mirror(150) AS ok_caught_up_after_on;

\echo '=== 4. pg_lake_engine.duckdb_replication = off: no apply; back on: catches up'
ALTER SYSTEM SET pg_lake_engine.duckdb_replication = off;
SELECT pg_reload_conf();
SELECT pg_sleep(2);
INSERT INTO gu_t SELECT g, g FROM generate_series(151, 200) g;
SELECT pg_sleep(4);
SELECT (SELECT count(*) FROM gu_t_duckdb_sync) = 150 AS ok_no_apply_while_off;
ALTER SYSTEM RESET pg_lake_engine.duckdb_replication;
SELECT pg_reload_conf();
SELECT pg_temp.wait_mirror(200) AS ok_caught_up_after_on;
SELECT sync_state = 'ACTIVE' AS ok_active,
       (SELECT count(*) FROM lake_sync.change_spool) = 0 AS ok_spool_empty
  FROM lake_sync.sync_tables WHERE heap_table_oid = 'gu_t'::regclass;

SELECT lake_sync.drop_sync('gu_t'::regclass);
DROP TABLE gu_t;
\echo '=== done'

-- pg_lake_engine.enable_duckdb_features (needs a restart): see
-- test/runtime_verify_enable_duckdb_features.sql.
