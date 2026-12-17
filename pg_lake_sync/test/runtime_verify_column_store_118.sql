-- Runtime verification of pg_lake_sync 1.18: upgrade from 1.17,
-- lake_sync.register_column_store / unregister_column_store, and the 1.18
-- column types of column-store tables (exact numeric, char(n) as varchar(n))
-- next to sync mirrors, which keep their types.
-- Run in a new, empty database as a superuser, with the pg_lake_sync 1.18
-- library installed and preloaded:
--   psql -X -d <new db> -v psql_bin=/path/to/psql -f test/runtime_verify_column_store_118.sql
-- psql_bin (default: psql) runs a second session for the cross-session checks;
-- it connects with this session's host, port, user and database.
-- Every "ok" column must be true.
\set ON_ERROR_STOP 1
\pset pager off
\if :{?psql_bin}
\else
\set psql_bin psql
\endif
\setenv LS_PSQL :psql_bin
\setenv PGHOST :HOST
\setenv PGPORT :PORT
\setenv PGUSER :USER
\setenv PGDATABASE :DBNAME

CREATE EXTENSION pg_lake_sync VERSION '1.17' CASCADE;
CREATE EXTENSION pg_lake CASCADE;

-- true when sql raises an error whose message contains pattern
CREATE FUNCTION pg_temp.raises(sql text, pattern text) RETURNS boolean LANGUAGE plpgsql AS $$
BEGIN
  EXECUTE sql;
  RETURN false;
EXCEPTION WHEN OTHERS THEN
  RAISE NOTICE 'expected error: %', SQLERRM;
  RETURN SQLERRM ILIKE '%' || pattern || '%';
END $$;

-- column list with types
CREATE FUNCTION pg_temp.cols(r regclass) RETURNS text LANGUAGE sql AS $$
  SELECT string_agg(attname || ' ' || format_type(atttypid, atttypmod), ', ' ORDER BY attnum)
  FROM pg_attribute WHERE attrelid = r AND attnum > 0 AND NOT attisdropped $$;

\echo '=== 1. 1.17 schema with the 1.18 library'
SELECT (SELECT extversion FROM pg_extension WHERE extname = 'pg_lake_sync') = '1.17' AS ok_start_17;
-- registered in lake_sync.column_store_tables by 1.17
CREATE TABLE cs_new17 (id int, n numeric(10,2)) USING duckdb;
-- the column types come from the library, so they change on a 1.17 schema too
CREATE TABLE cs_c17 (c char(2), m numeric) USING duckdb;
-- stands in for a USING duckdb table created before 1.17 (not registered)
CREATE TABLE cs_old (id int, v int) USING iceberg;
CREATE TABLE cs_heap (id int PRIMARY KEY, v int);
INSERT INTO cs_heap SELECT g, g FROM generate_series(1, 100) g;
SELECT lake_sync.create_sync('cs_heap');
SELECT pg_temp.cols('cs_c17') = 'c character varying(2), m numeric(38,9)' AS ok_types_on_17_schema,
       NOT EXISTS (SELECT 1 FROM pg_proc WHERE pronamespace = 'lake_sync'::regnamespace
                     AND proname = 'register_column_store') AS ok_no_register_fn_17;

\echo '=== 2. ALTER EXTENSION pg_lake_sync UPDATE TO 1.18'
ALTER EXTENSION pg_lake_sync UPDATE TO '1.18';
SELECT (SELECT extversion FROM pg_extension WHERE extname = 'pg_lake_sync') = '1.18' AS ok_version_18,
       (SELECT count(*) FROM pg_proc WHERE pronamespace = 'lake_sync'::regnamespace
          AND proname IN ('register_column_store', 'unregister_column_store', 'column_store_invalidate')) = 3
         AS ok_functions_added,
       NOT has_function_privilege('public', 'lake_sync.register_column_store(regclass)', 'EXECUTE')
   AND NOT has_function_privilege('public', 'lake_sync.unregister_column_store(regclass)', 'EXECUTE')
   AND NOT has_function_privilege('public', 'lake_sync.column_store_invalidate(oid)', 'EXECUTE')
         AS ok_not_public,
       (SELECT array_agg(relid::regclass::text ORDER BY relid::regclass::text)
          FROM lake_sync.column_store_tables) = ARRAY['cs_c17', 'cs_new17'] AS ok_registry_kept;

\echo '=== 3. register_column_store / unregister_column_store in this session'
CREATE FUNCTION cs_not_shippable(int) RETURNS int LANGUAGE plpgsql AS 'BEGIN RETURN $1; END';
INSERT INTO cs_old VALUES (1, 1), (2, 2);
-- not registered: an UPDATE that cannot be pushed down as a whole runs
UPDATE cs_old SET v = 10 WHERE cs_not_shippable(id) = 1;
SELECT lake_sync.register_column_store('cs_old') AS ok_register_first,
       NOT lake_sync.register_column_store('cs_old') AS ok_register_idempotent;
SELECT pg_temp.raises('UPDATE cs_old SET v = 11 WHERE cs_not_shippable(id) = 1',
                      'require full query pushdown') AS ok_registered_same_session;
SELECT lake_sync.unregister_column_store('cs_old') AS ok_unregister_first,
       NOT lake_sync.unregister_column_store('cs_old') AS ok_unregister_idempotent;
UPDATE cs_old SET v = 12 WHERE cs_not_shippable(id) = 1;
SELECT (SELECT v FROM cs_old WHERE id = 1) = 12 AS ok_unregistered_same_session;

\echo '=== 4. registration by another session takes effect here at once'
\! "$LS_PSQL" -X -Atc "SELECT 'other session registers: ' || lake_sync.register_column_store('cs_old')"
SELECT pg_temp.raises('UPDATE cs_old SET v = 13 WHERE cs_not_shippable(id) = 1',
                      'require full query pushdown') AS ok_registered_other_session;
\! "$LS_PSQL" -X -Atc "SELECT 'other session unregisters: ' || lake_sync.unregister_column_store('cs_old')"
UPDATE cs_old SET v = 14 WHERE cs_not_shippable(id) = 1;
SELECT (SELECT v FROM cs_old WHERE id = 1) = 14 AS ok_unregistered_other_session;

\echo '=== 5. heap tables, sync mirrors and roles that are not superusers are refused'
SELECT pg_temp.raises($$SELECT lake_sync.register_column_store('cs_heap')$$,
                      'is not a pg_lake Iceberg table') AS ok_reject_heap,
       pg_temp.raises($$SELECT lake_sync.register_column_store('cs_heap_duckdb_sync')$$,
                      'is the mirror of a synced table') AS ok_reject_mirror;
DROP ROLE IF EXISTS cs118_user;
CREATE ROLE cs118_user NOLOGIN;
SET ROLE cs118_user;
SELECT pg_temp.raises($$SELECT lake_sync.register_column_store('cs_old')$$,
                      'permission denied for function register_column_store') AS ok_register_superuser_only,
       pg_temp.raises($$SELECT lake_sync.unregister_column_store('cs_new17')$$,
                      'permission denied for function unregister_column_store') AS ok_unregister_superuser_only;
RESET ROLE;
DROP ROLE cs118_user;

\echo '=== 6. ADD COLUMN on a column-store table created before the upgrade'
ALTER TABLE cs_new17 ADD COLUMN c char(2), ADD COLUMN m numeric;
SELECT pg_temp.cols('cs_new17') = 'id integer, n numeric(10,2), c character varying(2), m numeric(38,9)'
         AS ok_add_column_converted;

\echo '=== 7. sync mirrors keep char(n) and are not registered'
CREATE TABLE cs_heap2 (id int PRIMARY KEY, c char(3), n numeric);
INSERT INTO cs_heap2 VALUES (1, 'xy', 1.5), (2, 'abc', 2.25);
SELECT lake_sync.create_sync('cs_heap2');
ALTER TABLE cs_heap2 ADD COLUMN c2 char(2);
SELECT lake_sync.force_sync('cs_heap2') AS ok_force_sync_heap2;
SELECT (SELECT format_type(atttypid, atttypmod) FROM pg_attribute
         WHERE attrelid = 'cs_heap2_duckdb_sync'::regclass AND attname = 'c') = 'character(3)' AS ok_mirror_char_kept,
       (SELECT format_type(atttypid, atttypmod) FROM pg_attribute
         WHERE attrelid = 'cs_heap2_duckdb_sync'::regclass AND attname = 'c2') = 'character(2)' AS ok_mirror_add_column_kept,
       (SELECT format_type(atttypid, atttypmod) FROM pg_attribute
         WHERE attrelid = 'cs_heap2_duckdb_sync'::regclass AND attname = 'n') <> 'numeric(38,9)' AS ok_mirror_numeric_unchanged,
       NOT EXISTS (SELECT 1 FROM lake_sync.column_store_tables
                    WHERE relid IN ('cs_heap_duckdb_sync'::regclass, 'cs_heap2_duckdb_sync'::regclass)) AS ok_mirrors_not_registered;

\echo '=== 8. incremental sync continues across the upgrade'
INSERT INTO cs_heap SELECT g, g FROM generate_series(101, 150) g;
UPDATE cs_heap SET v = -v WHERE id <= 10;
DELETE FROM cs_heap WHERE id BETWEEN 141 AND 150;
SELECT lake_sync.force_sync('cs_heap') AS ok_force_sync;
-- read the heap itself, not a routed mirror
SET lake_sync.auto_routing_enabled = off;
SELECT (SELECT count(*) FROM cs_heap) = 140
   AND (SELECT count(*) FROM cs_heap_duckdb_sync) = 140
   AND NOT EXISTS (SELECT id, v FROM cs_heap EXCEPT SELECT id, v FROM cs_heap_duckdb_sync)
   AND NOT EXISTS (SELECT id, v FROM cs_heap_duckdb_sync EXCEPT SELECT id, v FROM cs_heap) AS ok_heap_equals_mirror;
RESET lake_sync.auto_routing_enabled;

\echo '=== cleanup'
SELECT lake_sync.drop_sync('cs_heap2');
SELECT lake_sync.drop_sync('cs_heap');
DROP TABLE cs_new17, cs_c17, cs_old, cs_heap, cs_heap2;
DROP FUNCTION cs_not_shippable(int);
\echo '=== done'
