-- Runtime check (1.14): change-stream column mapping and apply error recovery.
--
--  * stored generated columns: pgoutput does not send them, apply computes them
--  * changes decoded before DROP / RENAME / ADD COLUMN (held back with
--    pause_sync): fields are matched by the Relation message, and columns the
--    change does not carry take the heap's fast default (attmissingval)
--  * a table without a primary key that has a generated column
--  * a mirror column renamed directly (behind the DDL hook): apply must put
--    the table in ERROR instead of writing NULLs, and resume_sync must retry
--    the batch once the mirror is repaired
--
-- Needs a working Iceberg location (pg_lake_iceberg.default_location_prefix),
-- pgduck_server, and the pg_lake_sync worker running in this database.
-- Run with: psql -X -v ON_ERROR_STOP=1 -f <this file>
\set ON_ERROR_STOP 1
SET lake_sync.auto_routing_enabled = off;

CREATE FUNCTION pg_temp.assert_same(heap regclass, mirror regclass, label text)
RETURNS void LANGUAGE plpgsql AS $$
DECLARE h bigint; m bigint;
BEGIN
    EXECUTE format('SELECT count(*) FROM (SELECT * FROM %s EXCEPT ALL SELECT * FROM %s) x', heap, mirror) INTO h;
    EXECUTE format('SELECT count(*) FROM (SELECT * FROM %s EXCEPT ALL SELECT * FROM %s) x', mirror, heap) INTO m;
    IF h <> 0 OR m <> 0 THEN
        RAISE EXCEPTION '%: heap and mirror differ (heap_only %, mirror_only %)', label, h, m;
    END IF;
    RAISE NOTICE '%: heap = mirror', label;
END $$;

-- wait until the worker moves the table to the wanted state; returns the last state seen
CREATE FUNCTION pg_temp.wait_state(heap regclass, want text, secs int DEFAULT 30)
RETURNS text LANGUAGE plpgsql AS $$
DECLARE s text;
BEGIN
    FOR i IN 1 .. secs * 2 LOOP
        SELECT sync_state INTO s FROM lake_sync.sync_tables WHERE heap_table_oid = heap;
        EXIT WHEN s = want;
        PERFORM pg_sleep(0.5);
    END LOOP;
    RETURN s;
END $$;

DROP TABLE IF EXISTS cmv_gen, cmv_drop, cmv_ren, cmv_add, cmv_gnp, cmv_err CASCADE;

-- -------------------------------------------- PK + stored generated column
CREATE TABLE cmv_gen (id int PRIMARY KEY, a int, g int GENERATED ALWAYS AS (a * 2) STORED, b text);
INSERT INTO cmv_gen (id, a, b) SELECT i, i, 'init' || i FROM generate_series(1, 20) i;
SELECT lake_sync.create_sync('cmv_gen');
INSERT INTO cmv_gen (id, a, b) SELECT i, i, 'inc' || i FROM generate_series(21, 30) i;
UPDATE cmv_gen SET a = a + 100, b = 'upd' WHERE id <= 3;
DELETE FROM cmv_gen WHERE id = 10;
SELECT lake_sync.force_sync('cmv_gen');
SELECT pg_temp.assert_same('cmv_gen', 'cmv_gen_duckdb_sync', 'generated column');
DO $$ BEGIN
    IF (SELECT g FROM cmv_gen_duckdb_sync WHERE id = 1) IS DISTINCT FROM 202 THEN
        RAISE EXCEPTION 'generated column was not computed on the mirror';
    END IF;
END $$;

-- ------------------------- changes decoded before DROP / RENAME / ADD COLUMN
CREATE TABLE cmv_drop (id int PRIMARY KEY, x text, y int);
CREATE TABLE cmv_ren  (id int PRIMARY KEY, a text, b text);
CREATE TABLE cmv_add  (id int PRIMARY KEY, v text);
INSERT INTO cmv_drop SELECT i, 'x' || i, i FROM generate_series(1, 20) i;
INSERT INTO cmv_ren  SELECT i, 'a' || i, 'b' || i FROM generate_series(1, 20) i;
INSERT INTO cmv_add  SELECT i, 'v' || i FROM generate_series(1, 20) i;
SELECT lake_sync.create_sync('cmv_drop');
SELECT lake_sync.create_sync('cmv_ren');
SELECT lake_sync.create_sync('cmv_add');
SELECT lake_sync.pause_sync('cmv_drop');
SELECT lake_sync.pause_sync('cmv_ren');
SELECT lake_sync.pause_sync('cmv_add');

INSERT INTO cmv_drop SELECT i, 'pre' || i, i FROM generate_series(21, 30) i;
UPDATE cmv_drop SET x = 'upd', y = y + 1000 WHERE id <= 3;
ALTER TABLE cmv_drop DROP COLUMN x;
INSERT INTO cmv_drop SELECT i, i FROM generate_series(31, 40) i;

INSERT INTO cmv_ren SELECT i, 'pa' || i, 'pb' || i FROM generate_series(21, 30) i;
ALTER TABLE cmv_ren RENAME COLUMN a TO a2;
INSERT INTO cmv_ren SELECT i, 'na' || i, 'nb' || i FROM generate_series(31, 40) i;
UPDATE cmv_ren SET a2 = 'upd' WHERE id <= 3;

INSERT INTO cmv_add SELECT i, 'pre' || i FROM generate_series(21, 30) i;
UPDATE cmv_add SET v = 'upd' WHERE id <= 3;
ALTER TABLE cmv_add ADD COLUMN z int DEFAULT 7;
ALTER TABLE cmv_add ADD COLUMN d date DEFAULT '2026-01-02';
ALTER TABLE cmv_add ADD COLUMN s text DEFAULT 'it''s {x}';
ALTER TABLE cmv_add ADD COLUMN n int;
INSERT INTO cmv_add (id, v) SELECT i, 'post' || i FROM generate_series(31, 40) i;
UPDATE cmv_add SET z = 99, n = 1 WHERE id = 25;

SELECT lake_sync.resume_sync('cmv_drop');
SELECT lake_sync.resume_sync('cmv_ren');
SELECT lake_sync.resume_sync('cmv_add');
SELECT lake_sync.force_sync('cmv_drop');
SELECT lake_sync.force_sync('cmv_ren');
SELECT lake_sync.force_sync('cmv_add');
SELECT pg_temp.assert_same('cmv_drop', 'cmv_drop_duckdb_sync', 'changes before DROP COLUMN');
SELECT pg_temp.assert_same('cmv_ren', 'cmv_ren_duckdb_sync', 'changes before RENAME COLUMN');
SELECT pg_temp.assert_same('cmv_add', 'cmv_add_duckdb_sync', 'changes before ADD COLUMN DEFAULT');

-- ------------------------------------- no PK + stored generated column
CREATE TABLE cmv_gnp (a int, g int GENERATED ALWAYS AS (a * 3) STORED, b text);
INSERT INTO cmv_gnp (a, b) SELECT i % 5, 'b' || (i % 5) FROM generate_series(1, 20) i;
SELECT lake_sync.create_sync('cmv_gnp');
INSERT INTO cmv_gnp (a, b) SELECT 1, 'b1' FROM generate_series(1, 3);
UPDATE cmv_gnp SET a = 9 WHERE ctid = (SELECT ctid FROM cmv_gnp WHERE a = 2 LIMIT 1);
DELETE FROM cmv_gnp WHERE ctid = (SELECT ctid FROM cmv_gnp WHERE a = 4 LIMIT 1);
SELECT lake_sync.force_sync('cmv_gnp');
SELECT pg_temp.assert_same('cmv_gnp', 'cmv_gnp_duckdb_sync', 'no PK + generated column');

-- ------------------------ apply error, resume_sync retries the batch (C4)
CREATE TABLE cmv_err (id int PRIMARY KEY, v text);
INSERT INTO cmv_err SELECT i, 'init' || i FROM generate_series(1, 100) i;
SELECT lake_sync.create_sync('cmv_err');

-- break the mirror behind the DDL hook
ALTER FOREIGN TABLE cmv_err_duckdb_sync RENAME COLUMN v TO v_broken;
INSERT INTO cmv_err SELECT i, 'during_error' FROM generate_series(101, 110) i;
UPDATE cmv_err SET v = 'upd' WHERE id <= 5;
DO $$
DECLARE s text; m text;
BEGIN
    s := pg_temp.wait_state('cmv_err', 'ERROR');
    SELECT error_message INTO m FROM lake_sync.sync_tables WHERE heap_table_oid = 'cmv_err'::regclass;
    IF s <> 'ERROR' OR m NOT LIKE '%column v is missing on mirror%' THEN
        RAISE EXCEPTION 'expected ERROR for the broken mirror, got state % (%)', s, m;
    END IF;
    IF EXISTS (SELECT 1 FROM cmv_err_duckdb_sync WHERE id > 100) THEN
        RAISE EXCEPTION 'apply wrote rows into the broken mirror';
    END IF;
END $$;

-- force_sync refuses a table in ERROR. The refusal is raised in the task
-- worker and re-raised in this session, so match the message, not the SQLSTATE.
DO $$ BEGIN
    PERFORM lake_sync.force_sync('cmv_err');
    RAISE EXCEPTION 'force_sync should refuse a table in ERROR';
EXCEPTION WHEN OTHERS THEN
    IF SQLERRM NOT LIKE '%resume_sync first%' THEN RAISE; END IF;
    RAISE NOTICE 'force_sync refused a table in ERROR: %', SQLERRM;
END $$;

-- repair the mirror; resume_sync retries the same batch
ALTER FOREIGN TABLE cmv_err_duckdb_sync RENAME COLUMN v_broken TO v;
SELECT lake_sync.resume_sync('cmv_err');
SELECT lake_sync.force_sync('cmv_err');
SELECT pg_temp.assert_same('cmv_err', 'cmv_err_duckdb_sync', 'resume after apply error');

-- pause / resume: changes made while paused arrive after resume
SELECT lake_sync.pause_sync('cmv_err');
INSERT INTO cmv_err SELECT i, 'paused' FROM generate_series(111, 150) i;
DO $$ BEGIN
    PERFORM pg_sleep(2);
    IF EXISTS (SELECT 1 FROM cmv_err_duckdb_sync WHERE id > 110) THEN
        RAISE EXCEPTION 'a paused table was applied';
    END IF;
END $$;
SELECT lake_sync.resume_sync('cmv_err');
SELECT lake_sync.force_sync('cmv_err');
SELECT pg_temp.assert_same('cmv_err', 'cmv_err_duckdb_sync', 'pause / resume');

SELECT table_name, sync_state FROM lake_sync.sync_status
WHERE table_name LIKE 'cmv\_%' ORDER BY 1;

SELECT lake_sync.drop_sync(t::regclass)
FROM unnest(ARRAY['cmv_gen','cmv_drop','cmv_ren','cmv_add','cmv_gnp','cmv_err']) t;
DROP TABLE cmv_gen, cmv_drop, cmv_ren, cmv_add, cmv_gnp, cmv_err;
\echo runtime_verify_column_mapping: PASS
