-- pg_lake_sync 1.1 -> 1.2
-- The mirror's table-level SELECT grants follow the heap's: set when the sync is
-- created and refreshed by force_sync. (The background worker part is in the C
-- library and takes effect with the new pg_lake_sync.so.)

-- Databases that were patched by hand before 1.2 already have sync_acl; drop it
-- so the definition below is the one that belongs to the extension. (DROP of a
-- function that is not there is a no-op.)
DROP FUNCTION IF EXISTS lake_sync.sync_acl(regclass);

-- make the mirror's table-level SELECT grants equal to the heap's (grant and revoke)
-- Usage: SELECT lake_sync.sync_acl('public.orders');
CREATE FUNCTION lake_sync.sync_acl(heap regclass)
 RETURNS void
 LANGUAGE plpgsql
 SECURITY DEFINER
 SET search_path = pg_catalog, pg_temp
AS $f$
DECLARE
    v_mirror regclass; v_owner oid; v_mowner oid; g oid;
BEGIN
    SELECT mirror_table_oid::regclass INTO v_mirror
    FROM lake_sync.sync_tables WHERE heap_table_oid = heap AND mirror_table_oid <> 0;
    IF v_mirror IS NULL THEN
        RETURN;
    END IF;
    SELECT relowner INTO v_owner FROM pg_class WHERE oid = heap;
    SELECT relowner INTO v_mowner FROM pg_class WHERE oid = v_mirror;
    -- revoke SELECT from mirror grantees that the heap no longer has
    FOR g IN
        SELECT DISTINCT a.grantee FROM pg_class c, aclexplode(c.relacl) a
        WHERE c.oid = v_mirror AND a.privilege_type = 'SELECT' AND a.grantee <> v_mowner
          AND a.grantee NOT IN (SELECT a2.grantee FROM pg_class c2, aclexplode(c2.relacl) a2
                                WHERE c2.oid = heap AND a2.privilege_type = 'SELECT')
    LOOP
        EXECUTE format('REVOKE SELECT ON %s FROM %s', v_mirror,
                       CASE WHEN g = 0 THEN 'PUBLIC' ELSE quote_ident(pg_get_userbyid(g)) END);
    END LOOP;
    -- grant SELECT to heap grantees
    FOR g IN
        SELECT DISTINCT a.grantee FROM pg_class c, aclexplode(c.relacl) a
        WHERE c.oid = heap AND a.privilege_type = 'SELECT' AND a.grantee <> v_owner
    LOOP
        EXECUTE format('GRANT SELECT ON %s TO %s', v_mirror,
                       CASE WHEN g = 0 THEN 'PUBLIC' ELSE quote_ident(pg_get_userbyid(g)) END);
    END LOOP;
END;
$f$;

CREATE OR REPLACE PROCEDURE lake_sync.create_sync(heap regclass)
 LANGUAGE plpgsql
AS $$
DECLARE
    v_schema text; v_name text; v_mirror text; v_mirror_oid oid;
    v_slot text; v_pub text; v_lsn pg_lsn;
BEGIN
    IF EXISTS (SELECT 1 FROM lake_sync.sync_tables WHERE heap_table_oid = heap) THEN
        RAISE EXCEPTION 'table % is already synced', heap;
    END IF;
    IF lake_sync.key_columns(heap) IS NULL THEN
        RAISE EXCEPTION 'table % needs a primary key to be synced', heap;
    END IF;
    IF current_setting('wal_level') <> 'logical' THEN
        RAISE EXCEPTION 'wal_level must be logical (restart required)';
    END IF;

    SELECT n.nspname, c.relname INTO v_schema, v_name
    FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
    WHERE c.oid = heap;

    v_mirror := v_name || '_duckdb_sync';
    v_slot := 'lake_sync_' || heap::oid;
    v_pub  := 'lake_sync_pub_' || heap::oid;

    -- step 1: publication + a visible INITIALIZING row, committed so the slot
    -- snapshot can see the publication
    EXECUTE format('CREATE PUBLICATION %I FOR TABLE %s', v_pub, heap);
    INSERT INTO lake_sync.sync_tables
        (heap_table_oid, mirror_table_oid, sync_state, replication_slot_name, publication_name)
    VALUES (heap, 0, 'INITIALIZING', v_slot, v_pub);
    COMMIT;

    -- step 2: slot, in a transaction that has not written anything
    SELECT lsn INTO v_lsn FROM pg_create_logical_replication_slot(v_slot, 'pgoutput');
    COMMIT;

    -- step 3: mirror table + initial copy; the slot pins the WAL so concurrent
    -- changes are replayed afterwards (INSERTs of copied rows become upserts)
    EXECUTE format('CREATE TABLE %I.%I (LIKE %s) USING iceberg', v_schema, v_mirror, heap);
    v_mirror_oid := format('%I.%I', v_schema, v_mirror)::regclass::oid;
    EXECUTE format('INSERT INTO %I.%I SELECT * FROM %s', v_schema, v_mirror, heap);


    UPDATE lake_sync.sync_tables
    SET mirror_table_oid = v_mirror_oid, sync_state = 'ACTIVE',
        last_sync_lsn = v_lsn, last_sync_time = now()
    WHERE heap_table_oid = heap;

    -- the router checks permissions on the mirror as well as on the heap;
    -- must run after mirror_table_oid is recorded
    PERFORM lake_sync.sync_acl(heap);
    COMMIT;
END;
$$;

CREATE OR REPLACE PROCEDURE lake_sync.force_sync(heap regclass, max_rounds int DEFAULT 1000,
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
    -- pick up GRANT/REVOKE made on the heap since the last sync
    PERFORM lake_sync.sync_acl(heap);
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
