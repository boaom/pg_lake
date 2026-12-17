-- Runtime check (1.16): stored generated columns on PostgreSQL 18 and the
-- 1.15 -> 1.16 upgrade.
--
--  * PostgreSQL 18 refuses UPDATE and DELETE on a table whose replica identity
--    contains a stored generated column that its publications do not publish.
--    create_sync sets REPLICA IDENTITY FULL on a table without a primary key,
--    so with the 1.15 shared publication (pubgencols = 'n') such a table can no
--    longer be updated once it is synced.
--  * ALTER EXTENSION ... UPDATE TO '1.16' sets publish_generated_columns =
--    stored on the existing shared publication, and changes made before the
--    upgrade are still applied after it.
--  * pool_prepare (create_sync) sets the option again on a shared publication
--    that lacks it.
--  * changes decoded before RENAME COLUMN (held back with pause_sync) carry the
--    generated column on PostgreSQL 18: apply matches the other columns by
--    position and still computes the generated one.
--  * a role that does not own a publication (create_sync run by a non-superuser)
--    gets a WARNING from publication_publish_gencols, not an error, and the
--    publication is left as it is. ALTER EXTENSION ... UPDATE needs a superuser,
--    so the upgrade itself never takes this branch.
--
-- Run in an empty scratch database where pg_lake_sync is not installed yet,
-- with a working Iceberg location (pg_lake_iceberg.default_location_prefix),
-- pgduck_server, and the pg_lake_sync worker:
--   psql -X -v ON_ERROR_STOP=1 -d <db> -f test/runtime_verify_gencols_upgrade.sql
-- The PostgreSQL 18 checks are skipped on older servers; everything else must
-- pass there too. The last line is PASS.
\set ON_ERROR_STOP 1
\pset pager off

CREATE EXTENSION pg_lake_sync VERSION '1.15' CASCADE;
SET lake_sync.auto_routing_enabled = off;

CREATE FUNCTION pg_temp.pg18() RETURNS boolean LANGUAGE sql AS $$
    SELECT current_setting('server_version_num')::int >= 180000
$$;

-- pubgencols of a publication; NULL before PostgreSQL 18
CREATE FUNCTION pg_temp.gencols(pub text) RETURNS text LANGUAGE plpgsql AS $$
DECLARE v text;
BEGIN
    IF NOT pg_temp.pg18() THEN RETURN NULL; END IF;
    EXECUTE 'SELECT pubgencols::text FROM pg_publication WHERE pubname = $1' INTO v USING pub;
    RETURN v;
END $$;

-- every publication of the extension has pubgencols = want (PostgreSQL 18 only)
CREATE FUNCTION pg_temp.assert_gencols(want text, label text) RETURNS void LANGUAGE plpgsql AS $$
DECLARE p text; v text; n int := 0;
BEGIN
    IF NOT pg_temp.pg18() THEN
        RAISE NOTICE '%: skipped before PostgreSQL 18', label;
        RETURN;
    END IF;
    FOR p IN SELECT publication_name FROM lake_sync.slot_pool
             UNION SELECT publication_name FROM lake_sync.sync_tables LOOP
        v := pg_temp.gencols(p);
        IF v IS DISTINCT FROM want THEN
            RAISE EXCEPTION '%: publication % has pubgencols %, expected %', label, p, v, want;
        END IF;
        n := n + 1;
    END LOOP;
    IF n = 0 THEN
        RAISE EXCEPTION '%: no publication of the extension found', label;
    END IF;
    RAISE NOTICE '%: pubgencols = % on % publication(s)', label, want, n;
END $$;

-- the table is ACTIVE and heap = mirror (generated columns included)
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

\echo '=== 1. at 1.15'
CREATE TABLE gu_pk (id int PRIMARY KEY, a int, g int GENERATED ALWAYS AS (a * 2) STORED, b text);
INSERT INTO gu_pk (id, a, b) SELECT i, i, 'init' || i FROM generate_series(1, 50) i;
CREATE TABLE gu_np (a int, g int GENERATED ALWAYS AS (a * 3) STORED, b text);
INSERT INTO gu_np (a, b) SELECT i % 7, 'b' || (i % 7) FROM generate_series(1, 30) i;
SELECT lake_sync.create_sync('gu_pk');
SELECT lake_sync.create_sync('gu_np');
DO $$ BEGIN
    IF (SELECT relreplident FROM pg_class WHERE oid = 'gu_np'::regclass) <> 'f' THEN
        RAISE EXCEPTION 'create_sync did not set REPLICA IDENTITY FULL on gu_np';
    END IF;
END $$;
SELECT pg_temp.assert_gencols('n', '1.15 shared publication');

-- the bug fixed by 1.16: on PostgreSQL 18 the user's own UPDATE fails
DO $$ BEGIN
    IF NOT pg_temp.pg18() THEN
        RAISE NOTICE 'UPDATE check at 1.15: skipped before PostgreSQL 18';
        RETURN;
    END IF;
    BEGIN
        UPDATE gu_np SET a = 9 WHERE ctid = (SELECT ctid FROM gu_np WHERE a = 2 LIMIT 1);
    EXCEPTION WHEN OTHERS THEN
        IF SQLERRM NOT LIKE 'cannot update table%' THEN RAISE; END IF;
        RAISE NOTICE 'UPDATE check at 1.15: fails as expected: %', SQLERRM;
        RETURN;
    END;
    RAISE EXCEPTION 'at 1.15 the UPDATE of gu_np was expected to fail on PostgreSQL 18';
END $$;

-- changes made at 1.15 that may still be in the slot when the upgrade runs
INSERT INTO gu_pk (id, a, b) SELECT i, i, 'pre' || i FROM generate_series(51, 60) i;
UPDATE gu_pk SET a = a + 100, b = 'pre_upd' WHERE id <= 5;
INSERT INTO gu_np (a, b) VALUES (5, 'pre');

\echo '=== 2. upgrade to 1.16'
ALTER EXTENSION pg_lake_sync UPDATE TO '1.16';
DO $$ BEGIN
    IF (SELECT extversion FROM pg_extension WHERE extname = 'pg_lake_sync') <> '1.16' THEN
        RAISE EXCEPTION 'pg_lake_sync was not upgraded to 1.16';
    END IF;
END $$;
SELECT pg_temp.assert_gencols('s', 'after the upgrade');
UPDATE gu_np SET a = 9 WHERE ctid = (SELECT ctid FROM gu_np WHERE a = 2 LIMIT 1);
DELETE FROM gu_np WHERE ctid = (SELECT ctid FROM gu_np WHERE a = 4 LIMIT 1);
INSERT INTO gu_np (a, b) SELECT 1, 'post' FROM generate_series(1, 3);
UPDATE gu_pk SET a = a + 1000 WHERE id BETWEEN 6 AND 10;
DELETE FROM gu_pk WHERE id BETWEEN 11 AND 15;
SELECT lake_sync.force_sync('gu_pk') AS forced_pk, lake_sync.force_sync('gu_np') AS forced_np;
SELECT pg_temp.assert_same('gu_pk', 'upgrade: PK + generated column');
SELECT pg_temp.assert_same('gu_np', 'upgrade: no PK + generated column');

\echo '=== 3. create_sync sets the option again on the shared publication'
DO $$ BEGIN
    IF NOT pg_temp.pg18() THEN
        RAISE NOTICE 'removing publish_generated_columns: skipped before PostgreSQL 18';
        RETURN;
    END IF;
    EXECUTE format('ALTER PUBLICATION %I SET (publish_generated_columns = none)',
                   (SELECT publication_name FROM lake_sync.slot_pool LIMIT 1));
END $$;
CREATE TABLE gu_new (a int, g int GENERATED ALWAYS AS (a + 1) STORED, b text);
INSERT INTO gu_new (a, b) SELECT i, 'n' || i FROM generate_series(1, 10) i;
SELECT lake_sync.create_sync('gu_new');
SELECT pg_temp.assert_gencols('s', 'create_sync after the option was removed');
UPDATE gu_new SET b = 'upd' WHERE a <= 3;
DELETE FROM gu_new WHERE a = 10;
SELECT lake_sync.force_sync('gu_new') AS forced_new;
SELECT pg_temp.assert_same('gu_new', 'pool_prepare restores publish_generated_columns');

\echo '=== 4. changes decoded before RENAME COLUMN'
SELECT lake_sync.pause_sync('gu_pk');
SELECT lake_sync.pause_sync('gu_np');
INSERT INTO gu_pk (id, a, b) SELECT i, i, 'ren' || i FROM generate_series(61, 70) i;
UPDATE gu_pk SET a = a + 1, b = 'before_rename' WHERE id BETWEEN 16 AND 20;
DELETE FROM gu_pk WHERE id BETWEEN 21 AND 23;
INSERT INTO gu_np (a, b) SELECT 6, 'ren' FROM generate_series(1, 2);
UPDATE gu_np SET a = 0 WHERE ctid = (SELECT ctid FROM gu_np WHERE a = 3 LIMIT 1);
DELETE FROM gu_np WHERE ctid = (SELECT ctid FROM gu_np WHERE a = 5 LIMIT 1);
ALTER TABLE gu_pk RENAME COLUMN b TO c;
ALTER TABLE gu_np RENAME COLUMN b TO c;
UPDATE gu_pk SET c = 'after_rename' WHERE id BETWEEN 24 AND 26;
INSERT INTO gu_np (a, c) VALUES (2, 'after_rename');
SELECT lake_sync.resume_sync('gu_pk');
SELECT lake_sync.resume_sync('gu_np');
SELECT lake_sync.force_sync('gu_pk') AS forced_pk, lake_sync.force_sync('gu_np') AS forced_np;
SELECT pg_temp.assert_same('gu_pk', 'rename: PK + generated column');
SELECT pg_temp.assert_same('gu_np', 'rename: no PK + generated column');

\echo '=== 5. a role that does not own the publication gets a WARNING, not an error'
SELECT pg_temp.pg18() AS is_pg18 \gset
\if :is_pg18
DROP PUBLICATION IF EXISTS gu_other_pub;
DO $$ BEGIN
    IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'gu_not_owner') THEN
        REVOKE ALL ON SCHEMA lake_sync FROM gu_not_owner;
        REVOKE ALL ON FUNCTION lake_sync.publication_publish_gencols(text) FROM gu_not_owner;
        DROP ROLE gu_not_owner;
    END IF;
END $$;
CREATE ROLE gu_not_owner NOLOGIN;
GRANT USAGE ON SCHEMA lake_sync TO gu_not_owner;
GRANT EXECUTE ON FUNCTION lake_sync.publication_publish_gencols(text) TO gu_not_owner;
CREATE PUBLICATION gu_other_pub WITH (publish_generated_columns = none);
SET ROLE gu_not_owner;
SELECT lake_sync.publication_publish_gencols('gu_other_pub');
RESET ROLE;
DO $$ BEGIN
    IF pg_temp.gencols('gu_other_pub') IS DISTINCT FROM 'n' THEN
        RAISE EXCEPTION 'non-owner: publication gu_other_pub was changed (pubgencols %)', pg_temp.gencols('gu_other_pub');
    END IF;
    RAISE NOTICE 'non-owner: no error, publication left unchanged (pubgencols = n)';
END $$;
DROP PUBLICATION gu_other_pub;
REVOKE ALL ON FUNCTION lake_sync.publication_publish_gencols(text) FROM gu_not_owner;
REVOKE ALL ON SCHEMA lake_sync FROM gu_not_owner;
DROP ROLE gu_not_owner;
\else
\echo 'non-owner publication check: skipped before PostgreSQL 18'
\endif

\echo 'runtime_verify_gencols_upgrade: PASS'
