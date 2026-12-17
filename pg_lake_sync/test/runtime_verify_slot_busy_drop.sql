-- Runtime check: DROP EXTENSION pg_lake_sync while another process holds the
-- shared replication slot.
--
-- The ProcessUtility hook drops the publications at once and the slots at
-- pre-commit, waiting up to 5 s for a process that has the slot acquired. If
-- the slot is still in use after that, it is left in place with
--   WARNING:  lake_sync: replication slot ... is still in use and was not dropped
-- (and a HINT to drop it later), and the DROP still commits.
--
-- The script holds the slot pool lock (so the sync worker does not take the
-- slot) and starts pg_recvlogical in the background with COPY TO PROGRAM to
-- hold the shared slot. It then checks that the DROP waited about 5 s, the
-- publication is gone and the slot is left, and finally stops pg_recvlogical and
-- drops the slot by hand. Check the psql output for the WARNING.
--
-- Destructive, test servers only: needs a superuser and replication access
-- over the local socket without a password. Run in an empty scratch database
-- where pg_lake is installed (CREATE EXTENSION pg_lake CASCADE):
--   psql -X -v ON_ERROR_STOP=1 -d <db> -f test/runtime_verify_slot_busy_drop.sql
-- The last line is PASS.
\set ON_ERROR_STOP 1
\pset pager off

SET lake_sync.auto_routing_enabled = off;
CREATE TABLE sb_t (id int PRIMARY KEY, v text);
INSERT INTO sb_t SELECT g, 'v' || g FROM generate_series(1, 100) g;
SELECT lake_sync.create_sync('sb_t');
SELECT lake_sync.force_sync('sb_t') AS forced;

CREATE TEMP TABLE sb_names AS
    SELECT slot_name::text AS slot, publication_name::text AS pub FROM lake_sync.slot_pool;
SELECT lake_sync.pool_lock_key() AS pool_key \gset
SELECT * FROM sb_names;

-- keep the sync worker's rounds off the shared slot
SELECT pg_advisory_lock(:pool_key);

\echo '=== 1. hold the shared slot with pg_recvlogical'
DO $$
DECLARE bindir text; sock text; s record; cmd text; holder int;
BEGIN
    SELECT setting INTO bindir FROM pg_config WHERE name = 'BINDIR';
    sock := trim(split_part(current_setting('unix_socket_directories'), ',', 1));
    SELECT * INTO s FROM sb_names;
    cmd := format('%s/pg_recvlogical -h %s -p %s -U %s -d %s -S %s --start --no-loop -f /dev/null '
                  '-o proto_version=1 -o publication_names=%s < /dev/null > /dev/null 2>&1 &',
                  bindir, sock, current_setting('port'), current_user, current_database(), s.slot, s.pub);
    EXECUTE format('COPY (SELECT 1) TO PROGRAM %L', cmd);
    -- pg_stat_activity is read once per transaction; clear that snapshot each pass
    FOR i IN 1 .. 60 LOOP
        PERFORM pg_stat_clear_snapshot();
        SELECT a.pid INTO holder FROM pg_replication_slots r JOIN pg_stat_activity a ON a.pid = r.active_pid
         WHERE r.slot_name = s.slot AND a.backend_type = 'walsender';
        EXIT WHEN holder IS NOT NULL;
        PERFORM pg_sleep(0.5);
    END LOOP;
    IF holder IS NULL THEN
        RAISE EXCEPTION 'pg_recvlogical did not acquire slot % (command: %)', s.slot, cmd;
    END IF;
    RAISE NOTICE 'slot % held by walsender %', s.slot, holder;
END $$;

\echo '=== 2. DROP EXTENSION waits about 5 s, then leaves the busy slot with a WARNING'
CREATE TEMP TABLE sb_t0 AS SELECT clock_timestamp() AS t0;
DROP EXTENSION pg_lake_sync;
DO $$
DECLARE waited interval; s record;
BEGIN
    waited := clock_timestamp() - (SELECT t0 FROM sb_t0);
    SELECT * INTO s FROM sb_names;
    IF EXISTS (SELECT 1 FROM pg_extension WHERE extname = 'pg_lake_sync') THEN
        RAISE EXCEPTION 'pg_lake_sync is still installed';
    END IF;
    IF waited < interval '4.5 seconds' OR waited > interval '8 seconds' THEN
        -- more than one 5 s wait means the busy slot was queued more than once
        RAISE EXCEPTION 'DROP EXTENSION returned after %, expected a wait of about 5 s', waited;
    END IF;
    IF EXISTS (SELECT 1 FROM pg_publication WHERE pubname = s.pub) THEN
        RAISE EXCEPTION 'publication % was not dropped', s.pub;
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_replication_slots WHERE slot_name = s.slot AND active) THEN
        RAISE EXCEPTION 'the busy slot % was expected to be left in place and active', s.slot;
    END IF;
    RAISE NOTICE 'DROP waited %, publication % dropped, busy slot % left in place', date_trunc('second', waited), s.pub, s.slot;
END $$;

\echo '=== 3. the left slot can be dropped once it is free'
SELECT pg_advisory_unlock(:pool_key);
DO $$
DECLARE s record;
BEGIN
    SELECT * INTO s FROM sb_names;
    PERFORM pg_terminate_backend(active_pid) FROM pg_replication_slots WHERE slot_name = s.slot AND active_pid IS NOT NULL;
    FOR i IN 1 .. 40 LOOP
        EXIT WHEN NOT EXISTS (SELECT 1 FROM pg_replication_slots WHERE slot_name = s.slot AND active);
        PERFORM pg_sleep(0.25);
    END LOOP;
    PERFORM pg_drop_replication_slot(s.slot);
    IF EXISTS (SELECT 1 FROM pg_replication_slots WHERE database = current_database()) THEN
        RAISE EXCEPTION 'replication slots of this database are left: %',
            (SELECT string_agg(slot_name, ', ') FROM pg_replication_slots WHERE database = current_database());
    END IF;
    RAISE NOTICE 'slot % dropped by hand; no slot of this database left', s.slot;
END $$;

\echo 'runtime_verify_slot_busy_drop: PASS'
