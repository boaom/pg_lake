-- pg_lake_sync 1.12 -> 1.13: a successful force_sync must have drained the available changes.
--
--   * Reaching max_rounds before catching up is now an error (it was a NOTICE
--     followed by a successful return), so force_sync() returning true really
--     means the mirror holds every change committed before the call.
--   * "Caught up" is measured against the WAL insert position taken when
--     force_sync starts, not only against an empty peek. Under continuous
--     writes the slot is never empty, but every transaction committed before
--     the call ends below that position; once last_sync_lsn reaches it (or a
--     peek returns nothing) the caller's changes are applied. Decoding emits
--     transactions in commit order, so reaching the target implies every
--     earlier commit was applied too.
--   * The sync state is checked after taking the per-table lock, so a
--     concurrent pause/drop/reset cannot slip in between check and work.
--   * The session-level advisory lock is released before every error raised
--     here (it would otherwise only be released when the task worker's
--     session ends).
\echo Use "ALTER EXTENSION pg_lake_sync UPDATE TO '1.13'" to load this file. \quit

CREATE OR REPLACE PROCEDURE lake_sync.force_sync_proc(heap regclass, max_rounds int DEFAULT 1000,
                                                    INOUT total bigint DEFAULT 0)
LANGUAGE plpgsql AS $p$
DECLARE
    r record;
    i int := 0;
    v_state text;
    v_target pg_lsn;
    v_last pg_lsn;
    v_key bigint := lake_sync.table_lock_key(heap);
BEGIN
    IF max_rounds IS NULL OR max_rounds < 1 THEN
        RAISE EXCEPTION 'max_rounds must be greater than zero';
    END IF;

    PERFORM pg_advisory_lock(v_key);

    -- Checked under the lock: the background worker, reset_sync and drop_sync
    -- take the same key.
    SELECT sync_state INTO v_state FROM lake_sync.sync_tables WHERE heap_table_oid = heap;
    IF v_state IS NULL THEN
        PERFORM pg_advisory_unlock(v_key);
        RAISE EXCEPTION 'table % is not synced', heap;
    END IF;
    IF v_state NOT IN ('ACTIVE', 'INITIALIZING') THEN
        PERFORM pg_advisory_unlock(v_key);
        RAISE EXCEPTION 'table % is in state %; resume_sync first', heap, v_state;
    END IF;

    -- Every transaction the caller committed before force_sync ends at or below
    -- the current insert position. apply_changes_ex flushes WAL up to its own
    -- insert position before peeking, so these changes are decodable.
    v_target := pg_current_wal_insert_lsn();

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

        SELECT last_sync_lsn INTO v_last FROM lake_sync.sync_tables WHERE heap_table_oid = heap;
        EXIT WHEN v_last IS NOT NULL AND v_last >= v_target;

        IF i >= max_rounds THEN
            PERFORM pg_advisory_unlock(v_key);
            RAISE EXCEPTION 'force_sync stopped after % rounds before confirming that all changes were applied', i
                USING HINT = 'Retry force_sync with a larger max_rounds value.';
        END IF;
    END LOOP;

    PERFORM pg_advisory_unlock(v_key);
END;
$p$;

-- Same signature and return type as 1.12, so CREATE OR REPLACE keeps grants and
-- dependencies. Only the contract comment changes: max_rounds exhaustion now
-- raises through run_task instead of returning true.
CREATE OR REPLACE FUNCTION lake_sync.force_sync(heap regclass, max_rounds int DEFAULT 1000)
RETURNS boolean LANGUAGE plpgsql AS $f$
BEGIN
    -- run_task raises on any failure, so reaching RETURN means the task finished
    -- and the mirror holds every change committed before this call. Running out
    -- of max_rounds before catching up is a failure (force_sync_proc raises).
    PERFORM lake_sync.run_task('force', heap, max_rounds::text);
    RETURN true;
END;
$f$;
