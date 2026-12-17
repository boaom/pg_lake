-- Runtime check (1.15 slot pool): a crash after a round committed and before
-- the shared slot moved.
--
-- A round of the shared slot commits the applied rows (last_sync_lsn), the
-- spooled messages of the other members (change_spool, spool_lsn) and
-- slot_pool.consumed_lsn in one transaction; pg_replication_slot_advance runs
-- in a later transaction. A crash in between leaves the slot behind
-- consumed_lsn, so the next round peeks the same transactions again. They must
-- be skipped (GREATEST(last_sync_lsn, spool_lsn)), not applied or spooled twice.
--
-- Phase 1 holds the pool lock so the sync worker cannot run a round, makes
-- changes on two pool tables, runs one round with apply_changes_ex (cw_a applied,
-- cw_b spooled, slot not advanced), checks that state, and then SIGKILLs its
-- own backend through COPY TO PROGRAM. The postmaster then runs crash recovery
-- and psql reports the lost connection (expected, exit 2).
-- Phase 2 checks that crash recovery happened (an unlogged table was reset),
-- waits for the sync worker to catch up, and checks heap = mirror both ways.
--
-- Test servers only: needs a superuser and restart_after_crash = on, and every
-- session on the server is disconnected by the crash. Run in an empty scratch
-- database where pg_lake is installed (CREATE EXTENSION pg_lake CASCADE):
--   psql -X -v ON_ERROR_STOP=1 -v phase=1 -d <db> -f test/runtime_verify_crash_window.sql
--   (wait until pg_isready succeeds)
--   psql -X -v ON_ERROR_STOP=1 -v phase=2 -d <db> -f test/runtime_verify_crash_window.sql
-- Phase 1 prints 'phase 1 done' before the crash; phase 2 ends with PASS.
\set ON_ERROR_STOP 1
\pset pager off

\if :{?phase}
\else
\echo 'runtime_verify_crash_window: set -v phase=1 or -v phase=2'
\quit
\endif

SET lake_sync.auto_routing_enabled = off;
-- The state checked after the crash (cw_state, cw_marker, the round itself) must be
-- durable before the kill. With synchronous_commit = off in the server config, the
-- last commits of this session would be lost by crash recovery (session setting only).
SET synchronous_commit = on;

-- 'h/m': heap rows missing from the mirror / mirror rows missing from the heap
CREATE FUNCTION pg_temp.diffs(heap regclass) RETURNS text LANGUAGE plpgsql AS $$
DECLARE h bigint; m bigint; mirror text := heap::text || '_duckdb_sync';
BEGIN
    EXECUTE format('SELECT count(*) FROM (SELECT * FROM %s EXCEPT ALL SELECT * FROM %s) x', heap, mirror) INTO h;
    EXECUTE format('SELECT count(*) FROM (SELECT * FROM %s EXCEPT ALL SELECT * FROM %s) x', mirror, heap) INTO m;
    RETURN h || '/' || m;
END $$;

SELECT :phase = 1 AS phase1 \gset
\if :phase1
\echo '=== phase 1: one round committed, slot not advanced'
DO $$ BEGIN
    IF current_setting('restart_after_crash')::boolean IS NOT TRUE THEN
        RAISE EXCEPTION 'restart_after_crash is off: the crash would shut the server down';
    END IF;
    IF EXISTS (SELECT 1 FROM pg_class WHERE relname IN ('cw_a', 'cw_b', 'cw_state', 'cw_marker')) THEN
        RAISE EXCEPTION 'run in an empty scratch database';
    END IF;
END $$;
CREATE TABLE cw_a (id int PRIMARY KEY, v text);
CREATE TABLE cw_b (id int PRIMARY KEY, v text);
INSERT INTO cw_a SELECT g, 'a' || g FROM generate_series(1, 200) g;
INSERT INTO cw_b SELECT g, 'b' || g FROM generate_series(1, 200) g;
SELECT lake_sync.create_sync('cw_a');
SELECT lake_sync.create_sync('cw_b');
SELECT lake_sync.force_sync('cw_a') AS forced_a, lake_sync.force_sync('cw_b') AS forced_b;

-- reset by crash recovery: proves in phase 2 that the server did crash
CREATE UNLOGGED TABLE cw_marker (x int);
INSERT INTO cw_marker VALUES (1);

-- the sync worker takes the same lock for its rounds: keep it out until the crash
SELECT pg_advisory_lock(lake_sync.pool_lock_key());

INSERT INTO cw_a SELECT g, 'a2_' || g FROM generate_series(201, 260) g;
UPDATE cw_a SET v = 'upd' WHERE id <= 20;
DELETE FROM cw_a WHERE id BETWEEN 21 AND 30;
INSERT INTO cw_b SELECT g, 'b2_' || g FROM generate_series(201, 260) g;
UPDATE cw_b SET v = 'upd' WHERE id <= 20;
DELETE FROM cw_b WHERE id BETWEEN 21 AND 30;
BEGIN;
UPDATE cw_a SET v = 'both' WHERE id = 40;
UPDATE cw_b SET v = 'both' WHERE id = 40;
COMMIT;

-- One round of the shared slot: cw_a applied, cw_b spooled, the slot not advanced.
-- apply_changes_ex (the force_sync path) flushes the WAL first. Plain apply_changes
-- reads only flushed WAL, which with synchronous_commit = off may not hold these
-- commits yet, so the round would read nothing.
SELECT applied AS applied_a, peeked AS peeked_a FROM lake_sync.apply_changes_ex('cw_a');

CREATE TABLE cw_state AS
SELECT p.consumed_lsn, s.confirmed_flush_lsn AS slot_lsn,
       (SELECT count(*) FROM lake_sync.change_spool WHERE heap_table_oid = 'cw_b'::regclass) AS spooled_b,
       (SELECT spool_lsn FROM lake_sync.sync_tables WHERE heap_table_oid = 'cw_b'::regclass) AS spool_lsn_b,
       (SELECT count(*) FROM cw_b) AS heap_rows_b
  FROM lake_sync.slot_pool p JOIN pg_replication_slots s ON s.slot_name = p.slot_name
 WHERE s.database = current_database();
SELECT * FROM cw_state;
DO $$ DECLARE st cw_state;
BEGIN
    SELECT * INTO st FROM cw_state;
    IF st.consumed_lsn IS NULL OR st.consumed_lsn <= st.slot_lsn THEN
        RAISE EXCEPTION 'expected consumed_lsn % ahead of the slot (%)', st.consumed_lsn, st.slot_lsn;
    END IF;
    IF st.spooled_b = 0 OR st.spool_lsn_b IS NULL THEN
        RAISE EXCEPTION 'expected spooled changes of cw_b (rows %, spool_lsn %)', st.spooled_b, st.spool_lsn_b;
    END IF;
    IF pg_temp.diffs('cw_a') <> '0/0' THEN
        RAISE EXCEPTION 'cw_a was not applied by the round: %', pg_temp.diffs('cw_a');
    END IF;
    IF pg_temp.diffs('cw_b') = '0/0' THEN
        RAISE EXCEPTION 'cw_b was expected to be behind its heap before the crash';
    END IF;
    RAISE NOTICE 'before the crash: slot % < consumed %, cw_b spooled % messages, cw_a 0/0, cw_b %',
        st.slot_lsn, st.consumed_lsn, st.spooled_b, pg_temp.diffs('cw_b');
END $$;

\echo 'phase 1 done: killing this backend; the server runs crash recovery and psql loses the connection'
DO $$ BEGIN
    EXECUTE format('COPY (SELECT 1) TO PROGRAM %L', 'kill -9 ' || pg_backend_pid());
END $$;
\echo 'runtime_verify_crash_window: the backend was not killed'
\quit 3
\endif

\echo '=== phase 2: after crash recovery'
DO $$ BEGIN
    IF to_regclass('cw_state') IS NULL THEN
        RAISE EXCEPTION 'run phase 1 first';
    END IF;
    IF (SELECT count(*) FROM cw_marker) <> 0 THEN
        RAISE EXCEPTION 'the unlogged marker table was not reset: no crash recovery happened';
    END IF;
    IF (SELECT p.consumed_lsn FROM lake_sync.slot_pool p) < (SELECT consumed_lsn FROM cw_state) THEN
        RAISE EXCEPTION 'slot_pool.consumed_lsn went back after the crash';
    END IF;
    RAISE NOTICE 'crash recovery happened; the committed round survived';
END $$;

-- 'ok' once the worker has caught up, else what is still missing
CREATE FUNCTION pg_temp.status() RETURNS text LANGUAGE plpgsql AS $$
DECLARE r text := '';
BEGIN
    IF EXISTS (SELECT 1 FROM lake_sync.sync_tables WHERE sync_state <> 'ACTIVE') THEN
        r := r || ' not ACTIVE: ' || (SELECT string_agg(heap_table_oid::regclass || '=' || sync_state || coalesce(' (' || error_message || ')', ''), ', ')
                                      FROM lake_sync.sync_tables WHERE sync_state <> 'ACTIVE');
    END IF;
    IF EXISTS (SELECT 1 FROM lake_sync.change_spool) THEN
        r := r || ' spool rows: ' || (SELECT count(*) FROM lake_sync.change_spool);
    END IF;
    IF (SELECT s.confirmed_flush_lsn FROM lake_sync.slot_pool p JOIN pg_replication_slots s ON s.slot_name = p.slot_name)
       < (SELECT consumed_lsn FROM cw_state) THEN
        r := r || ' slot not advanced past the pre-crash round';
    END IF;
    IF pg_temp.diffs('cw_a') <> '0/0' THEN r := r || ' cw_a ' || pg_temp.diffs('cw_a'); END IF;
    IF pg_temp.diffs('cw_b') <> '0/0' THEN r := r || ' cw_b ' || pg_temp.diffs('cw_b'); END IF;
    RETURN CASE WHEN r = '' THEN 'ok' ELSE r END;
END $$;

CREATE FUNCTION pg_temp.wait_ok(secs int) RETURNS text LANGUAGE plpgsql AS $$
DECLARE r text;
BEGIN
    FOR i IN 1 .. secs LOOP
        r := pg_temp.status();
        IF r = 'ok' THEN RETURN r; END IF;
        PERFORM pg_sleep(1);
    END LOOP;
    RETURN r;
END $$;

DO $$ DECLARE r text := pg_temp.wait_ok(180);
BEGIN
    IF r <> 'ok' THEN
        RAISE EXCEPTION 'the sync worker did not catch up after the crash:%', r;
    END IF;
    IF (SELECT count(*) FROM cw_b_duckdb_sync) <> (SELECT heap_rows_b FROM cw_state) THEN
        RAISE EXCEPTION 'cw_b mirror has % rows, heap had %', (SELECT count(*) FROM cw_b_duckdb_sync), (SELECT heap_rows_b FROM cw_state);
    END IF;
    RAISE NOTICE 'after the crash: worker caught up, cw_a 0/0, cw_b 0/0, spool empty, slot advanced';
END $$;

-- and syncing goes on as before
INSERT INTO cw_a SELECT g, 'a3_' || g FROM generate_series(261, 280) g;
UPDATE cw_b SET v = 'after' WHERE id BETWEEN 41 AND 50;
SELECT lake_sync.force_sync('cw_a') AS forced_a, lake_sync.force_sync('cw_b') AS forced_b;
DO $$ BEGIN
    IF pg_temp.diffs('cw_a') <> '0/0' OR pg_temp.diffs('cw_b') <> '0/0' THEN
        RAISE EXCEPTION 'after more changes: cw_a %, cw_b %', pg_temp.diffs('cw_a'), pg_temp.diffs('cw_b');
    END IF;
    RAISE NOTICE 'later changes: cw_a 0/0, cw_b 0/0';
END $$;

\echo 'runtime_verify_crash_window: PASS'
