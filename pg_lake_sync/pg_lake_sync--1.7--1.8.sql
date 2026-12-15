-- pg_lake_sync 1.7 -> 1.8: drop_sync removes the mirror; create_sync_proc replaces orphan mirrors
\echo Use "ALTER EXTENSION pg_lake_sync UPDATE TO '1.8'" to load this file. \quit

-- internal: drop a mirror relation (iceberg mirrors are foreign tables)
CREATE FUNCTION lake_sync.drop_mirror_rel(rel oid)
RETURNS void LANGUAGE plpgsql AS $f$
DECLARE
    v_kind "char";
BEGIN
    SELECT relkind INTO v_kind FROM pg_class WHERE oid = rel;
    IF NOT FOUND THEN
        RETURN;
    END IF;
    IF v_kind = 'f' THEN
        EXECUTE format('DROP FOREIGN TABLE IF EXISTS %s', rel::regclass);
    ELSE
        EXECUTE format('DROP TABLE IF EXISTS %s', rel::regclass);
    END IF;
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
    IF EXISTS (SELECT 1 FROM pg_replication_slots WHERE slot_name = r.replication_slot_name) THEN
        PERFORM pg_drop_replication_slot(r.replication_slot_name);
    END IF;
    EXECUTE format('DROP PUBLICATION IF EXISTS %I', r.publication_name);
    IF r.mirror_table_oid IS NOT NULL AND r.mirror_table_oid <> 0 THEN
        PERFORM lake_sync.drop_mirror_rel(r.mirror_table_oid);
    END IF;
    DELETE FROM lake_sync.sync_tables WHERE heap_table_oid = heap;
    DELETE FROM lake_sync.pending_creates WHERE heap_table_oid = heap;
END;
$$;

CREATE OR REPLACE PROCEDURE lake_sync.create_sync_proc(IN heap regclass, IN mirror_storage text DEFAULT 'duckdb')
LANGUAGE plpgsql AS $p$
DECLARE
    v_schema text; v_name text; v_mirror text; v_mirror_oid oid; v_existing regclass;
    v_slot text; v_pub text; v_lsn pg_lsn; v_persist "char"; v_ispart bool; v_kind "char";
BEGIN
    IF lower(mirror_storage) NOT IN ('duckdb','iceberg') THEN
        RAISE EXCEPTION 'unknown mirror storage %, expected duckdb or iceberg', mirror_storage;
    END IF;
    SELECT c.relpersistence, c.relispartition, c.relkind, n.nspname, c.relname
      INTO v_persist, v_ispart, v_kind, v_schema, v_name
    FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace WHERE c.oid = heap;
    v_mirror := v_name || '_duckdb_sync';

    -- already synced: still an error (explicit duplicate create_sync)
    IF EXISTS (SELECT 1 FROM lake_sync.sync_tables WHERE heap_table_oid = heap) THEN
        RAISE EXCEPTION 'mirror table %.% already exists', v_schema, v_mirror;
    END IF;
    v_existing := to_regclass(format('%I.%I', v_schema, v_mirror));
    IF v_existing IS NOT NULL THEN
        IF EXISTS (SELECT 1 FROM lake_sync.sync_tables WHERE mirror_table_oid = v_existing::oid) THEN
            RAISE EXCEPTION 'mirror table %.% already exists and belongs to another synced table', v_schema, v_mirror;
        END IF;
        -- orphan left by an older drop_sync or a crashed create: replace it
        RAISE NOTICE 'dropping orphan mirror table %.%', v_schema, v_mirror;
        PERFORM lake_sync.drop_mirror_rel(v_existing::oid);
    END IF;

    IF v_persist = 't' THEN RAISE EXCEPTION 'temporary table % cannot be synced', heap; END IF;
    IF v_persist = 'u' THEN RAISE EXCEPTION 'unlogged table % cannot be synced (changes are not WAL-logged)', heap; END IF;
    IF v_ispart THEN RAISE EXCEPTION 'partition % cannot be synced directly; create sync on the partitioned parent table', heap; END IF;
    IF lake_sync.key_columns(heap) IS NULL THEN
        RAISE EXCEPTION 'table % needs a primary key to be synced', heap;
    END IF;
    IF current_setting('wal_level') <> 'logical' THEN
        RAISE EXCEPTION 'wal_level must be logical (restart required)';
    END IF;

    v_slot := 'lake_sync_' || heap::oid;
    v_pub  := 'lake_sync_pub_' || heap::oid;

    EXECUTE format('CREATE PUBLICATION %I FOR TABLE %s', v_pub, heap);
    INSERT INTO lake_sync.sync_tables
        (heap_table_oid, mirror_table_oid, mirror_storage_type, sync_state, replication_slot_name, publication_name)
    VALUES (heap, 0, lower(mirror_storage), 'INITIALIZING', v_slot, v_pub);
    COMMIT;

    SELECT lsn INTO v_lsn FROM pg_create_logical_replication_slot(v_slot, 'pgoutput');
    COMMIT;

    EXECUTE format('CREATE TABLE %I.%I (LIKE %s) USING iceberg', v_schema, v_mirror, heap);
    v_mirror_oid := format('%I.%I', v_schema, v_mirror)::regclass::oid;
    EXECUTE format('INSERT INTO %I.%I SELECT * FROM %s', v_schema, v_mirror, heap);

    UPDATE lake_sync.sync_tables
    SET mirror_table_oid = v_mirror_oid, sync_state = 'ACTIVE',
        last_sync_lsn = v_lsn, last_sync_time = now()
    WHERE heap_table_oid = heap;

    PERFORM lake_sync.sync_acl(heap);
    COMMIT;
END;
$p$;

-- queue entries whose heap table no longer exists
DELETE FROM lake_sync.pending_creates p
WHERE NOT EXISTS (SELECT 1 FROM pg_class c WHERE c.oid = p.heap_table_oid);
