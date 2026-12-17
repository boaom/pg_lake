-- runtime_verify_drop_extension.sql
--
-- Uninstalling pg_lake_sync must not leave its replication slots and
-- publications behind, and a rolled-back uninstall must keep them.
--
-- DESTRUCTIVE: drops and reinstalls pg_lake_engine, pg_lake_table,
-- pg_lake_iceberg, pg_lake_copy, pg_lake and pg_lake_sync in the current
-- database. Run it only in a scratch database with pg_lake_sync installed:
--
--   psql -v ON_ERROR_STOP=1 -d <scratch db> -f test/runtime_verify_drop_extension.sql
--
-- Covers:
--   1. BEGIN; DROP EXTENSION pg_lake_engine CASCADE; ROLLBACK      -> kept
--   2. SAVEPOINT; DROP EXTENSION pg_lake_sync; ROLLBACK TO SAVEPOINT -> kept
--   3. DROP EXTENSION pg_lake_engine CASCADE                      -> 0 slots, 0 pubs
--   4. reinstall, create_sync again                               -> syncs
--   5. DROP EXTENSION pg_lake_sync alone                          -> 0 slots, 0 pubs
\set ON_ERROR_STOP 1
SET client_min_messages = warning;

CREATE EXTENSION IF NOT EXISTS pg_lake_sync CASCADE;

-- slots, publications and pg_lake_sync installs in this database
CREATE FUNCTION pg_temp.expect(label text, want_slots int, want_pubs int, want_ext int)
RETURNS void LANGUAGE plpgsql AS $$
DECLARE
    s int;
    p int;
    e int;
BEGIN
    -- per-table objects (before 1.15) and the shared slot pool (1.15)
    SELECT count(*) INTO s FROM pg_replication_slots
     WHERE database = current_database()
       AND (slot_name LIKE 'lake\_sync\_%' OR slot_name LIKE 'sync\_pool\_slot\_%');
    SELECT count(*) INTO p FROM pg_publication
     WHERE pubname LIKE 'lake\_sync\_pub\_%' OR pubname LIKE 'sync\_pool\_pub\_%';
    SELECT count(*) INTO e FROM pg_extension WHERE extname = 'pg_lake_sync';
    IF s <> want_slots OR p <> want_pubs OR e <> want_ext THEN
        RAISE EXCEPTION '%: got % slots, % publications, % pg_lake_sync; want %, %, %',
            label, s, p, e, want_slots, want_pubs, want_ext;
    END IF;
END;
$$;

-- dynamic SQL: the mirror is dropped and recreated during the test
CREATE FUNCTION pg_temp.assert_same(label text)
RETURNS void LANGUAGE plpgsql AS $$
DECLARE
    a bigint;
    b bigint;
BEGIN
    EXECUTE 'SELECT count(*) FROM (SELECT * FROM public.dex_a EXCEPT ALL '
            'SELECT * FROM public.dex_a_duckdb_sync) x' INTO a;
    EXECUTE 'SELECT count(*) FROM (SELECT * FROM public.dex_a_duckdb_sync EXCEPT ALL '
            'SELECT * FROM public.dex_a) x' INTO b;
    IF a <> 0 OR b <> 0 THEN
        RAISE EXCEPTION '%: heap and mirror differ (% / % rows)', label, a, b;
    END IF;
END;
$$;

-- leftovers of an aborted earlier run (sql_drop cleans a synced table up)
DROP FOREIGN TABLE IF EXISTS dex_a_duckdb_sync;
DROP TABLE IF EXISTS dex_a;
SELECT pg_temp.expect('start', 0, 0, 1);

CREATE TABLE dex_a (id int PRIMARY KEY, v text);
INSERT INTO dex_a SELECT g, 'a' || g FROM generate_series(1, 20) g;
SELECT lake_sync.create_sync('public.dex_a'::regclass);
SELECT lake_sync.force_sync('public.dex_a'::regclass);
SELECT pg_temp.expect('synced', 1, 1, 1);
SELECT pg_temp.assert_same('synced');
\echo step 1: rolled-back cascade keeps slot and publication
BEGIN;
DROP EXTENSION pg_lake_engine CASCADE;
ROLLBACK;
SELECT pg_temp.expect('after ROLLBACK', 1, 1, 1);
INSERT INTO dex_a VALUES (21, 'a21');
SELECT lake_sync.force_sync('public.dex_a'::regclass);
SELECT pg_temp.assert_same('after ROLLBACK');

\echo step 2: ROLLBACK TO SAVEPOINT keeps slot and publication
BEGIN;
SAVEPOINT s;
DROP EXTENSION pg_lake_sync;
ROLLBACK TO SAVEPOINT s;
COMMIT;
SELECT pg_temp.expect('after ROLLBACK TO SAVEPOINT', 1, 1, 1);
INSERT INTO dex_a VALUES (22, 'a22');
SELECT lake_sync.force_sync('public.dex_a'::regclass);
SELECT pg_temp.assert_same('after ROLLBACK TO SAVEPOINT');

\echo step 3: DROP EXTENSION pg_lake_engine CASCADE removes slot and publication
DROP EXTENSION pg_lake_engine CASCADE;
SELECT pg_temp.expect('after cascade drop', 0, 0, 0);
DO $$
BEGIN
    IF to_regclass('public.dex_a_duckdb_sync') IS NOT NULL THEN
        RAISE EXCEPTION 'after cascade drop: mirror still exists';
    END IF;
    IF (SELECT count(*) FROM public.dex_a) <> 22 THEN
        RAISE EXCEPTION 'after cascade drop: heap table lost rows';
    END IF;
END;
$$;

\echo step 4: reinstall and sync again
CREATE EXTENSION IF NOT EXISTS pg_lake CASCADE;
CREATE EXTENSION IF NOT EXISTS pg_lake_sync CASCADE;
SELECT lake_sync.create_sync('public.dex_a'::regclass);
INSERT INTO dex_a VALUES (23, 'a23');
SELECT lake_sync.force_sync('public.dex_a'::regclass);
SELECT pg_temp.expect('after reinstall', 1, 1, 1);
SELECT pg_temp.assert_same('after reinstall');

\echo step 5: DROP EXTENSION pg_lake_sync alone removes slot and publication
DROP EXTENSION pg_lake_sync;
SELECT pg_temp.expect('after DROP EXTENSION pg_lake_sync', 0, 0, 0);
-- the mirror is not an extension member: it stays and is dropped by hand
DROP FOREIGN TABLE dex_a_duckdb_sync;

-- leave the database as it was found
CREATE EXTENSION pg_lake_sync CASCADE;
DROP TABLE dex_a;
SELECT pg_temp.expect('end', 0, 0, 1);

\echo runtime_verify_drop_extension: PASS
