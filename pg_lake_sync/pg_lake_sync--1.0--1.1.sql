\echo Use "ALTER EXTENSION pg_lake_sync UPDATE TO '1.1'" to load this file. \quit

-- advance the slot after the apply transaction committed (crash-safe ordering)
CREATE FUNCTION lake_sync.advance_slot(regclass)
 RETURNS void
 LANGUAGE c STRICT
AS 'MODULE_PATHNAME', 'pg_lake_sync_advance_slot';

CREATE FUNCTION lake_sync.pause_sync(heap regclass)
 RETURNS void
 LANGUAGE plpgsql
AS $$
BEGIN
    UPDATE lake_sync.sync_tables SET sync_state = 'PAUSED'
    WHERE heap_table_oid = heap AND sync_state IN ('ACTIVE','ERROR');
    IF NOT FOUND THEN
        RAISE EXCEPTION 'table % is not synced or not pausable', heap;
    END IF;
END;
$$;

CREATE FUNCTION lake_sync.resume_sync(heap regclass)
 RETURNS void
 LANGUAGE plpgsql
AS $$
BEGIN
    UPDATE lake_sync.sync_tables
    SET sync_state = 'ACTIVE', error_message = NULL
    WHERE heap_table_oid = heap AND sync_state IN ('PAUSED','ERROR');
    IF NOT FOUND THEN
        RAISE EXCEPTION 'table % is not paused or in error', heap;
    END IF;
END;
$$;

-- like apply_changes, but also reports how many raw messages the slot returned.
-- peeked = 0 means the slot has nothing left (really caught up); applied = 0
-- with peeked > 0 only means the whole batch was already applied.
CREATE FUNCTION lake_sync.apply_changes_ex(regclass, max_changes int DEFAULT 10000,
                                           OUT applied bigint, OUT peeked bigint)
 RETURNS record
 LANGUAGE c STRICT
AS 'MODULE_PATHNAME', 'pg_lake_sync_apply_changes_ex';

-- Drain the slot. A PROCEDURE so that every round can COMMIT: the slot only
-- advances after the apply transaction has committed, and without advancing,
-- the next peek would return the same first batch again.
-- Usage: CALL lake_sync.force_sync('public.orders');
CREATE PROCEDURE lake_sync.force_sync(heap regclass, max_rounds int DEFAULT 1000,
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
    total := 0;
    LOOP
        SELECT * INTO r FROM lake_sync.apply_changes_ex(heap);
        total := total + r.applied;
        COMMIT;                              -- apply + last_sync_lsn durable
        PERFORM lake_sync.advance_slot(heap);
        COMMIT;                              -- slot moved past the batch
        i := i + 1;
        EXIT WHEN r.peeked = 0;
        IF i >= max_rounds THEN
            RAISE NOTICE 'force_sync stopped after % rounds, more changes may remain', i;
            EXIT;
        END IF;
    END LOOP;
END;
$$;

-- rebuild from scratch: recreate the slot, wipe the mirror, recopy.
-- A PROCEDURE: the slot must be created before this transaction writes anything.
-- Usage: CALL lake_sync.reset_sync('public.orders');
CREATE PROCEDURE lake_sync.reset_sync(heap regclass)
 LANGUAGE plpgsql
AS $$
DECLARE
    r lake_sync.sync_tables%ROWTYPE; v_lsn pg_lsn; v_mirror text;
BEGIN
    SELECT * INTO r FROM lake_sync.sync_tables WHERE heap_table_oid = heap;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'table % is not synced', heap;
    END IF;
    COMMIT;  -- end the read-only transaction so nothing has been written yet

    -- step 1: new slot first (no writes yet in this transaction)
    IF EXISTS (SELECT 1 FROM pg_replication_slots WHERE slot_name = r.replication_slot_name) THEN
        PERFORM pg_drop_replication_slot(r.replication_slot_name);
    END IF;
    SELECT lsn INTO v_lsn FROM pg_create_logical_replication_slot(r.replication_slot_name, 'pgoutput');
    COMMIT;

    -- step 2: wipe and recopy the mirror
    UPDATE lake_sync.sync_tables SET sync_state = 'INITIALIZING' WHERE heap_table_oid = heap;
    v_mirror := r.mirror_table_oid::regclass::text;
    EXECUTE format('DELETE FROM %s', v_mirror);
    EXECUTE format('INSERT INTO %s SELECT * FROM %s', v_mirror, heap);

    UPDATE lake_sync.sync_tables
    SET sync_state = 'ACTIVE', last_sync_lsn = v_lsn, last_sync_time = now(), error_message = NULL
    WHERE heap_table_oid = heap;
    COMMIT;
END;
$$;

-- clean removal of one table's sync (keeps the mirror table)
CREATE FUNCTION lake_sync.drop_sync(heap regclass)
 RETURNS void
 LANGUAGE plpgsql
AS $$
DECLARE
    r lake_sync.sync_tables%ROWTYPE;
BEGIN
    SELECT * INTO r FROM lake_sync.sync_tables WHERE heap_table_oid = heap;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'table % is not synced', heap;
    END IF;
    IF EXISTS (SELECT 1 FROM pg_replication_slots WHERE slot_name = r.replication_slot_name) THEN
        PERFORM pg_drop_replication_slot(r.replication_slot_name);
    END IF;
    EXECUTE format('DROP PUBLICATION IF EXISTS %I', r.publication_name);
    DELETE FROM lake_sync.sync_tables WHERE heap_table_oid = heap;
END;
$$;
