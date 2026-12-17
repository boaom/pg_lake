-- Runtime check (1.17): the 1.16 -> 1.17 upgrade.
--
--  * With the 1.17 library and the 1.16 schema (before ALTER EXTENSION ...
--    UPDATE), CREATE TABLE ... USING duckdb works and registers nothing, and
--    UPDATE / DELETE keep pg_lake's behaviour.
--  * At 1.16 DROP TABLE by a role that is not a superuser fails ("permission
--    denied for table pending_creates"); after the upgrade it works.
--  * ALTER EXTENSION pg_lake_sync UPDATE TO '1.17' creates
--    lake_sync.column_store_tables as a member of the extension. It starts
--    empty: column-store tables created before the upgrade are not listed and
--    keep pg_lake's behaviour. The upgrade also makes lake_sync.on_sql_drop
--    SECURITY DEFINER.
--  * A synced table keeps syncing across the upgrade (changes made before and
--    after it). Its mirror is not a column-store table, and DROP TABLE still
--    removes its sync and mirror.
--  * A USING duckdb table created after the upgrade is listed, and its UPDATE /
--    DELETE require full query pushdown.
--
-- Run as a superuser in an empty scratch database where pg_lake_sync is not
-- installed yet. It needs a working Iceberg location
-- (pg_lake_iceberg.default_location_prefix), pgduck_server, and the
-- pg_lake_sync 1.17 library preloaded:
--   psql -X -v ON_ERROR_STOP=1 -d <db> -f test/runtime_verify_column_store_upgrade.sql
-- The last line is PASS.
\set ON_ERROR_STOP 1
\pset pager off

CREATE EXTENSION pg_lake_sync VERSION '1.16' CASCADE;
SET lake_sync.auto_routing_enabled = off;

-- raise unless cond is true
CREATE FUNCTION pg_temp.ok(cond boolean, label text) RETURNS text LANGUAGE plpgsql AS $$
BEGIN
  IF cond IS NOT TRUE THEN
    RAISE EXCEPTION 'FAIL: %', label;
  END IF;
  RETURN 'ok: ' || label;
END $$;

-- true when sql raises an error whose message contains pattern
CREATE FUNCTION pg_temp.raises(sql text, pattern text) RETURNS boolean LANGUAGE plpgsql AS $$
BEGIN
  EXECUTE sql;
  RETURN false;
EXCEPTION WHEN OTHERS THEN
  RAISE NOTICE 'expected error: %', SQLERRM;
  RETURN SQLERRM ILIKE '%' || pattern || '%';
END $$;

-- the table is ACTIVE and heap = mirror
CREATE FUNCTION pg_temp.assert_same(heap regclass, label text) RETURNS void LANGUAGE plpgsql AS $$
DECLARE h bigint; m bigint; s text; e text; mirror text := heap::text || '_duckdb_sync';
BEGIN
    SELECT sync_state, error_message INTO s, e FROM lake_sync.sync_tables WHERE heap_table_oid = heap;
    IF s IS DISTINCT FROM 'ACTIVE' THEN
        RAISE EXCEPTION '%: % is in state % (%)', label, heap, s, e;
    END IF;
    EXECUTE format('SELECT count(*) FROM (SELECT * FROM %s EXCEPT ALL SELECT * FROM %s) x', heap, mirror) INTO h;
    EXECUTE format('SELECT count(*) FROM (SELECT * FROM %s EXCEPT ALL SELECT * FROM %s) x', mirror, heap) INTO m;
    IF h <> 0 OR m <> 0 THEN
        RAISE EXCEPTION '%: heap and mirror differ (heap_only %, mirror_only %)', label, h, m;
    END IF;
    RAISE NOTICE '%: heap = mirror', label;
END $$;

\echo '=== 1. 1.17 library with the 1.16 schema'
SELECT pg_temp.ok((SELECT extversion FROM pg_extension WHERE extname = 'pg_lake_sync') = '1.16',
                  'installed at 1.16');
CREATE TABLE cu_heap (id int, v int);
INSERT INTO cu_heap VALUES (1, 10), (2, 20);
CREATE TABLE cu_old (id int, v int) USING duckdb;
INSERT INTO cu_old VALUES (1, 1), (2, 2);
-- not a pushdownable UPDATE, but nothing is checked before 1.17
UPDATE cu_old SET v = (SELECT h.v FROM cu_heap h WHERE h.id = cu_old.id);
SELECT pg_temp.ok(to_regclass('lake_sync.column_store_tables') IS NULL, '1.16: no registry'),
       pg_temp.ok((SELECT relkind FROM pg_class WHERE oid = 'cu_old'::regclass) = 'f',
                  '1.16: USING duckdb is a pg_lake table'),
       pg_temp.ok((SELECT string_agg(id || ':' || v, ',' ORDER BY id) FROM cu_old) = '1:10,2:20',
                  '1.16: UPDATE with a heap subquery keeps pg_lake behaviour');
CREATE TABLE cu_old_tmp (id int) USING duckdb;
DROP TABLE cu_old_tmp;
SELECT pg_temp.ok(to_regclass('cu_old_tmp') IS NULL, '1.16: DROP of a USING duckdb table');

\echo '=== 2. at 1.16 a role that is not a superuser cannot DROP TABLE'
DROP ROLE IF EXISTS cu_plain;
CREATE ROLE cu_plain;
GRANT CREATE, USAGE ON SCHEMA public TO cu_plain;
SET ROLE cu_plain;
CREATE TABLE cu_user_heap (id int);
SELECT pg_temp.raises('DROP TABLE cu_user_heap', 'permission denied for table pending_creates')
       AS drop_fails_at_116 \gset
RESET ROLE;
SELECT pg_temp.ok(:'drop_fails_at_116'::boolean, '1.16: non-superuser DROP TABLE fails (the bug 1.17 fixes)');
DROP TABLE cu_user_heap;

\echo '=== 3. a synced table, with changes made at 1.16'
CREATE TABLE cu_sync (id int PRIMARY KEY, v int, t text);
INSERT INTO cu_sync SELECT i, i, 'init' FROM generate_series(1, 40) i;
SELECT lake_sync.create_sync('cu_sync');
-- may still be in the slot when the upgrade runs
INSERT INTO cu_sync SELECT i, i, 'pre' FROM generate_series(41, 50) i;
UPDATE cu_sync SET v = v + 100, t = 'pre_upd' WHERE id <= 5;
DELETE FROM cu_sync WHERE id BETWEEN 6 AND 8;

\echo '=== 4. upgrade to 1.17'
ALTER EXTENSION pg_lake_sync UPDATE TO '1.17';
SELECT pg_temp.ok((SELECT extversion FROM pg_extension WHERE extname = 'pg_lake_sync') = '1.17',
                  'upgraded to 1.17'),
       pg_temp.ok(to_regclass('lake_sync.column_store_tables') IS NOT NULL, 'registry created'),
       pg_temp.ok(EXISTS (SELECT 1 FROM pg_depend d JOIN pg_extension e ON e.oid = d.refobjid
                          WHERE d.classid = 'pg_class'::regclass
                            AND d.objid = 'lake_sync.column_store_tables'::regclass
                            AND e.extname = 'pg_lake_sync' AND d.deptype = 'e'),
                  'registry is a member of the extension'),
       pg_temp.ok((SELECT count(*) FROM lake_sync.column_store_tables) = 0,
                  'tables created before the upgrade are not listed'),
       pg_temp.ok((SELECT prosecdef FROM pg_proc WHERE oid = 'lake_sync.on_sql_drop()'::regprocedure),
                  'on_sql_drop is SECURITY DEFINER'),
       pg_temp.ok(has_table_privilege('cu_plain', 'lake_sync.column_store_tables', 'SELECT')
                  AND NOT has_table_privilege('cu_plain', 'lake_sync.column_store_tables', 'INSERT')
                  AND NOT has_table_privilege('cu_plain', 'lake_sync.column_store_tables', 'DELETE'),
                  'PUBLIC can read the registry but not write it');

\echo '=== 5. a column-store table created before the upgrade keeps pg_lake behaviour'
UPDATE cu_old SET v = (SELECT h.v + 1 FROM cu_heap h WHERE h.id = cu_old.id);
SELECT pg_temp.ok((SELECT string_agg(id || ':' || v, ',' ORDER BY id) FROM cu_old) = '1:11,2:21',
                  'pre-upgrade table: UPDATE with a heap subquery still runs');

\echo '=== 6. a column-store table created after the upgrade is listed and checked'
CREATE TABLE cu_new (id int, v int) USING duckdb;
INSERT INTO cu_new VALUES (1, 1), (2, 2);
SELECT pg_temp.ok(EXISTS (SELECT 1 FROM lake_sync.column_store_tables WHERE relid = 'cu_new'::regclass),
                  'new table registered'),
       pg_temp.ok(pg_temp.raises('UPDATE cu_new SET v = (SELECT h.v FROM cu_heap h WHERE h.id = cu_new.id)',
                                 'require full query pushdown'),
                  'new table: heap subquery UPDATE rejected'),
       pg_temp.ok(pg_temp.raises('DELETE FROM cu_new WHERE id IN (SELECT id FROM cu_heap)',
                                 'require full query pushdown'),
                  'new table: heap subquery DELETE rejected');
UPDATE cu_new SET v = v * 3 WHERE id = 2;
DELETE FROM cu_new WHERE id = 1;
SELECT pg_temp.ok((SELECT string_agg(id || ':' || v, ',' ORDER BY id) FROM cu_new) = '2:6',
                  'new table: pushdownable UPDATE and DELETE run');

\echo '=== 7. the synced table keeps syncing after the upgrade'
INSERT INTO cu_sync SELECT i, i, 'post' FROM generate_series(51, 60) i;
UPDATE cu_sync SET v = v + 1000 WHERE id BETWEEN 9 AND 12;
DELETE FROM cu_sync WHERE id BETWEEN 13 AND 15;
-- heap DML is not affected by the column-store check
UPDATE cu_sync SET t = 'from_heap' WHERE id IN (SELECT id FROM cu_heap);
SELECT lake_sync.force_sync('cu_sync') AS forced;
SELECT pg_temp.assert_same('cu_sync', 'sync across the upgrade');
SELECT pg_temp.ok(NOT EXISTS (SELECT 1 FROM lake_sync.column_store_tables c
                              JOIN lake_sync.sync_tables s ON s.mirror_table_oid = c.relid),
                  'mirrors are not column-store tables');

\echo '=== 8. after the upgrade a role that is not a superuser can DROP TABLE'
SET ROLE cu_plain;
CREATE TABLE cu_user_heap2 (id int);
DROP TABLE cu_user_heap2;
RESET ROLE;
SELECT pg_temp.ok(to_regclass('cu_user_heap2') IS NULL, '1.17: non-superuser DROP TABLE');

\echo '=== 9. DROP TABLE still removes a sync and a registry row'
SELECT mirror_table_oid AS cu_mirror FROM lake_sync.sync_tables
 WHERE heap_table_oid = 'cu_sync'::regclass \gset
SELECT 'cu_new'::regclass::oid AS cu_new_oid \gset
DROP TABLE cu_sync;
DROP TABLE cu_new;
SELECT pg_temp.ok(NOT EXISTS (SELECT 1 FROM lake_sync.sync_tables WHERE mirror_table_oid = :cu_mirror),
                  'sync row removed'),
       pg_temp.ok(NOT EXISTS (SELECT 1 FROM pg_class WHERE oid = :cu_mirror), 'mirror dropped'),
       pg_temp.ok(NOT EXISTS (SELECT 1 FROM lake_sync.column_store_tables WHERE relid = :cu_new_oid),
                  'registry row removed');

DROP TABLE cu_old, cu_heap;
REVOKE CREATE, USAGE ON SCHEMA public FROM cu_plain;
DROP ROLE cu_plain;
SELECT pg_temp.ok((SELECT count(*) FROM lake_sync.column_store_tables) = 0, 'registry empty at the end');
\echo PASS
