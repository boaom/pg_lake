-- pg_lake_sync 1.10 -> 1.11: drop_sync and the sql_drop trigger take the per-table advisory lock
\echo Use "ALTER EXTENSION pg_lake_sync UPDATE TO '1.11'" to load this file. \quit

-- Transaction-level lock (same tag as the worker's session lock): neither function
-- COMMITs, so it is released automatically on commit or error.
CREATE OR REPLACE FUNCTION lake_sync.drop_sync(heap regclass)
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
    PERFORM pg_advisory_xact_lock(lake_sync.table_lock_key(heap));   -- wait for a running worker poll
    EXECUTE format('DROP PUBLICATION IF EXISTS %I', r.publication_name);
    IF r.mirror_table_oid IS NOT NULL AND r.mirror_table_oid <> 0 THEN
        PERFORM lake_sync.drop_mirror_rel(r.mirror_table_oid);
    END IF;
    DELETE FROM lake_sync.sync_tables WHERE heap_table_oid = heap;
    DELETE FROM lake_sync.pending_creates WHERE heap_table_oid = heap;
    -- last: slot drop is not transactional; an error here rolls the rest back
    PERFORM lake_sync.drop_slot_retry(r.replication_slot_name, true);
END;
$$;

CREATE OR REPLACE FUNCTION lake_sync.on_sql_drop()
RETURNS event_trigger LANGUAGE plpgsql AS $f$
DECLARE
    o record;
    r lake_sync.sync_tables%ROWTYPE;
BEGIN
    FOR o IN SELECT objid FROM pg_event_trigger_dropped_objects()
             WHERE classid = 'pg_class'::regclass AND objsubid = 0
               AND object_type IN ('table', 'partitioned table')
    LOOP
        DELETE FROM lake_sync.pending_creates WHERE heap_table_oid = o.objid;
        SELECT * INTO r FROM lake_sync.sync_tables WHERE heap_table_oid = o.objid;
        CONTINUE WHEN NOT FOUND;

        -- oid key computed inline: the regclass no longer resolves after the drop
        PERFORM pg_advisory_xact_lock((1280004953::bigint << 32) | o.objid::bigint);
        EXECUTE format('DROP PUBLICATION IF EXISTS %I', r.publication_name);
        IF r.mirror_table_oid IS NOT NULL AND r.mirror_table_oid <> 0 THEN
            PERFORM lake_sync.drop_mirror_rel(r.mirror_table_oid);
        END IF;
        DELETE FROM lake_sync.sync_tables WHERE heap_table_oid = o.objid;
        -- never block the user's DROP TABLE on a busy slot
        PERFORM lake_sync.drop_slot_retry(r.replication_slot_name, false);
    END LOOP;
END;
$f$;
