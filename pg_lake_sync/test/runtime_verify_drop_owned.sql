-- Runtime check: DROP OWNED BY the role that owns pg_lake_sync.
--
-- DROP OWNED takes pg_lake_sync (and the sql_drop trigger with it) away like
-- DROP EXTENSION, so the ProcessUtility hook has to drop the replication slots
-- and publications itself: the publications at once, the slots at pre-commit.
-- ROLLBACK must keep both; COMMIT must leave none behind.
--
-- Destructive. Run as a superuser in an empty scratch database where no
-- pg_lake extension is installed yet (the script installs them as a new role
-- do_owner and drops everything that role owns):
--   psql -X -v ON_ERROR_STOP=1 -d <db> -f test/runtime_verify_drop_owned.sql
-- The last line is PASS.
\set ON_ERROR_STOP 1
\pset pager off

DO $$ BEGIN
    IF EXISTS (SELECT 1 FROM pg_extension WHERE extname IN ('pg_lake', 'pg_lake_table', 'pg_lake_sync')) THEN
        RAISE EXCEPTION 'run in an empty scratch database: pg_lake is installed here';
    END IF;
    IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'do_owner') THEN
        RAISE EXCEPTION 'role do_owner exists already';
    END IF;
END $$;

-- The owner is a NOLOGIN role on PostgreSQL 17 and later: the lake_sync task
-- worker then logs in as the session user and switches to it with SET ROLE.
-- Before 17, pg_extension_base cannot start its attached workers (used to write
-- the mirror) as a NOLOGIN role, so the owner may log in there.
SELECT current_setting('server_version_num')::int >= 170000 AS nologin_owner \gset
\if :nologin_owner
CREATE ROLE do_owner SUPERUSER NOLOGIN;
\else
CREATE ROLE do_owner SUPERUSER LOGIN;
\endif
SET ROLE do_owner;
CREATE EXTENSION pg_lake CASCADE;
CREATE EXTENSION IF NOT EXISTS pg_lake_sync;
SET lake_sync.auto_routing_enabled = off;
CREATE TABLE do_pk (id int PRIMARY KEY, v text);
CREATE TABLE do_np (a int, b text);
INSERT INTO do_pk SELECT g, 'v' || g FROM generate_series(1, 100) g;
INSERT INTO do_np SELECT g % 5, 'b' || g FROM generate_series(1, 50) g;
SELECT lake_sync.create_sync('do_pk');
SELECT lake_sync.create_sync('do_np');
SELECT lake_sync.force_sync('do_pk') AS forced_pk, lake_sync.force_sync('do_np') AS forced_np;
RESET ROLE;

DO $$ BEGIN
    IF (SELECT extowner::regrole::text FROM pg_extension WHERE extname = 'pg_lake_sync') <> 'do_owner' THEN
        RAISE EXCEPTION 'pg_lake_sync is not owned by do_owner';
    END IF;
END $$;

-- the slots and publications of the extension (a temp table: not owned by do_owner)
CREATE TEMP TABLE do_names AS
    SELECT slot_name::text AS slot, publication_name::text AS pub FROM lake_sync.slot_pool
    UNION SELECT replication_slot_name::text, publication_name::text FROM lake_sync.sync_tables;
SELECT * FROM do_names ORDER BY 1;

CREATE FUNCTION pg_temp.counts(OUT slots int, OUT pubs int) LANGUAGE sql AS $$
    SELECT (SELECT count(*)::int FROM pg_replication_slots WHERE slot_name IN (SELECT slot FROM do_names)),
           (SELECT count(*)::int FROM pg_publication WHERE pubname IN (SELECT pub FROM do_names))
$$;

DO $$ DECLARE c record;
BEGIN
    SELECT * INTO c FROM pg_temp.counts();
    IF c.slots = 0 OR c.pubs = 0 THEN
        RAISE EXCEPTION 'expected the extension''s slot and publication before DROP OWNED (slots %, pubs %)', c.slots, c.pubs;
    END IF;
END $$;

\echo '=== 1. DROP OWNED rolled back keeps the slot and the publication'
BEGIN;
DROP OWNED BY do_owner;
ROLLBACK;
DO $$ DECLARE c record; n int;
BEGIN
    SELECT * INTO c FROM pg_temp.counts();
    SELECT count(*) INTO n FROM do_names;
    IF NOT EXISTS (SELECT 1 FROM pg_extension WHERE extname = 'pg_lake_sync') THEN
        RAISE EXCEPTION 'pg_lake_sync is gone after ROLLBACK';
    END IF;
    IF c.pubs <> (SELECT count(DISTINCT pub) FROM do_names) OR c.slots <> (SELECT count(DISTINCT slot) FROM do_names) THEN
        RAISE EXCEPTION 'after ROLLBACK: slots %, publications % (expected all of them)', c.slots, c.pubs;
    END IF;
    RAISE NOTICE 'rollback: extension, % slot(s) and % publication(s) kept', c.slots, c.pubs;
END $$;
SET lake_sync.auto_routing_enabled = off;
INSERT INTO do_pk SELECT g, 'after_rollback' FROM generate_series(101, 110) g;
SELECT lake_sync.force_sync('do_pk') AS forced_after_rollback;
DO $$ DECLARE h bigint; m bigint;
BEGIN
    SELECT count(*) INTO h FROM (SELECT * FROM do_pk EXCEPT ALL SELECT * FROM do_pk_duckdb_sync) x;
    SELECT count(*) INTO m FROM (SELECT * FROM do_pk_duckdb_sync EXCEPT ALL SELECT * FROM do_pk) x;
    IF h <> 0 OR m <> 0 THEN
        RAISE EXCEPTION 'after ROLLBACK the sync does not work: %/%', h, m;
    END IF;
    RAISE NOTICE 'rollback: syncing still works (0/0)';
END $$;

\echo '=== 2. DROP OWNED committed leaves no slot or publication'
DROP OWNED BY do_owner;
DO $$ DECLARE c record;
BEGIN
    SELECT * INTO c FROM pg_temp.counts();
    IF EXISTS (SELECT 1 FROM pg_extension WHERE extname = 'pg_lake_sync') THEN
        RAISE EXCEPTION 'pg_lake_sync still installed after DROP OWNED';
    END IF;
    IF c.slots <> 0 OR c.pubs <> 0 THEN
        RAISE EXCEPTION 'left behind after DROP OWNED: % slot(s), % publication(s)', c.slots, c.pubs;
    END IF;
    IF EXISTS (SELECT 1 FROM pg_replication_slots WHERE database = current_database()) THEN
        RAISE EXCEPTION 'a replication slot of this database is left: %',
            (SELECT string_agg(slot_name, ', ') FROM pg_replication_slots WHERE database = current_database());
    END IF;
    IF to_regclass('do_pk') IS NOT NULL OR to_regclass('do_pk_duckdb_sync') IS NOT NULL THEN
        RAISE EXCEPTION 'tables of do_owner are left';
    END IF;
    RAISE NOTICE 'commit: extension, slots and publications dropped';
END $$;
DROP ROLE do_owner;

\echo 'runtime_verify_drop_owned: PASS'
