-- pg_lake_sync 1.8 -> 1.9: busy-slot retry in drop_sync; clean up sync state when a synced heap table is dropped
\echo Use "ALTER EXTENSION pg_lake_sync UPDATE TO '1.9'" to load this file. \quit

-- internal: drop a replication slot, retrying while the apply worker holds it (up to ~10s).
-- Returns true if the slot is gone afterwards.
CREATE FUNCTION lake_sync.drop_slot_retry(slot text, raise_on_busy boolean DEFAULT true)
RETURNS boolean LANGUAGE plpgsql AS $f$
DECLARE
    i int;
BEGIN
    IF slot IS NULL THEN
        RETURN true;
    END IF;
    FOR i IN 1..20 LOOP
        BEGIN
            IF NOT EXISTS (SELECT 1 FROM pg_replication_slots WHERE slot_name = slot) THEN
                RETURN true;
            END IF;
            PERFORM pg_drop_replication_slot(slot);
            RETURN true;
        EXCEPTION WHEN object_in_use THEN
            PERFORM pg_sleep(0.5);
        END;
    END LOOP;
    IF raise_on_busy THEN
        RAISE EXCEPTION 'replication slot % is still in use after 10s', slot
            USING ERRCODE = 'object_in_use';
    END IF;
    RAISE WARNING 'lake_sync: replication slot % is still in use and was not dropped; drop it manually', slot;
    RETURN false;
END;
$f$;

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

-- sql_drop: when a synced heap table is dropped, remove its slot, publication, mirror and catalog rows
CREATE FUNCTION lake_sync.on_sql_drop()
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

CREATE EVENT TRIGGER lake_sync_on_drop ON sql_drop
    EXECUTE FUNCTION lake_sync.on_sql_drop();
