-- pg_lake_sync 1.9 -> 1.10: force/reset serialize with the apply worker through a per-table advisory lock
\echo Use "ALTER EXTENSION pg_lake_sync UPDATE TO '1.10'" to load this file. \quit

-- key shared with the worker (src/pg_lake_sync.c, LAKE_SYNC_LOCK_CLASS = 0x4C4B5359)
CREATE FUNCTION lake_sync.table_lock_key(heap regclass)
RETURNS bigint LANGUAGE sql IMMUTABLE AS $f$
    SELECT (1280004953::bigint << 32) | heap::oid::bigint
$f$;

-- Session-level lock: the procedures COMMIT, so a transaction lock would be lost.
-- On error the lock is released when the session ends (the task worker's libpq
-- session closes right away; an exception block cannot wrap COMMIT).
CREATE OR REPLACE PROCEDURE lake_sync.force_sync_proc(heap regclass, max_rounds int DEFAULT 1000,
                                                    INOUT total bigint DEFAULT 0)
 LANGUAGE plpgsql
AS $$
DECLARE
    r record; i int := 0; v_state text;
BEGIN
    SELECT sync_state INTO v_state FROM lake_sync.sync_tables WHERE heap_table_oid = heap;
    IF v_state IS NULL THEN
        RAISE EXCEPTION 'table % is not synced', heap;
    END IF;
    IF v_state NOT IN ('ACTIVE','INITIALIZING') THEN
        RAISE EXCEPTION 'table % is in state %; resume_sync first', heap, v_state;
    END IF;
    PERFORM pg_advisory_lock(lake_sync.table_lock_key(heap));   -- waits for a running worker poll
    PERFORM lake_sync.sync_acl(heap);
    total := 0;
    LOOP
        SELECT * INTO r FROM lake_sync.apply_changes_ex(heap);
        total := total + r.applied;
        COMMIT;
        PERFORM lake_sync.advance_slot(heap);
        COMMIT;
        i := i + 1;
        EXIT WHEN r.peeked = 0;
        IF i >= max_rounds THEN
            RAISE NOTICE 'force_sync stopped after % rounds, more changes may remain', i;
            EXIT;
        END IF;
    END LOOP;
    PERFORM pg_advisory_unlock(lake_sync.table_lock_key(heap));
END;
$$;

CREATE OR REPLACE PROCEDURE lake_sync.reset_sync_proc(IN heap regclass)
LANGUAGE plpgsql AS $p$
DECLARE
    r lake_sync.sync_tables%ROWTYPE; v_lsn pg_lsn; v_mirror text;
BEGIN
    SELECT * INTO r FROM lake_sync.sync_tables WHERE heap_table_oid = heap;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'table % is not synced', heap;
    END IF;
    PERFORM pg_advisory_lock(lake_sync.table_lock_key(heap));   -- worker stays off the table until the end
    COMMIT;
    PERFORM lake_sync.drop_slot_retry(r.replication_slot_name, true);
    SELECT lsn INTO v_lsn FROM pg_create_logical_replication_slot(r.replication_slot_name, 'pgoutput');
    COMMIT;
    UPDATE lake_sync.sync_tables SET sync_state = 'INITIALIZING' WHERE heap_table_oid = heap;
    v_mirror := r.mirror_table_oid::regclass::text;
    EXECUTE format('DELETE FROM %s', v_mirror);
    EXECUTE format('INSERT INTO %s SELECT * FROM %s', v_mirror, heap);
    UPDATE lake_sync.sync_tables
    SET sync_state = 'ACTIVE', last_sync_lsn = v_lsn, last_sync_time = now(), error_message = NULL
    WHERE heap_table_oid = heap;
    COMMIT;
    PERFORM pg_advisory_unlock(lake_sync.table_lock_key(heap));
    RAISE NOTICE 'Sync reset completed for table with OID %', heap::oid;
END;
$p$;
