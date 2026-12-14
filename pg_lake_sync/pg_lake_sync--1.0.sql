-- pg_lake_sync 1.0
-- complain if script is sourced in psql, rather than via CREATE EXTENSION
\echo Use "CREATE EXTENSION pg_lake_sync" to load this file. \quit


CREATE TABLE lake_sync.sync_tables (
    heap_table_oid      oid PRIMARY KEY,
    mirror_table_oid    oid NOT NULL,
    mirror_storage_type text NOT NULL DEFAULT 'iceberg',
    sync_state          text NOT NULL DEFAULT 'INITIALIZING'
        CHECK (sync_state IN ('INITIALIZING','ACTIVE','PAUSED','ERROR')),
    replication_slot_name text NOT NULL,
    publication_name    text NOT NULL,
    last_sync_lsn       pg_lsn,
    last_sync_time      timestamptz,
    error_message       text,
    created_at          timestamptz NOT NULL DEFAULT now()
);
GRANT USAGE ON SCHEMA lake_sync TO PUBLIC;
GRANT SELECT ON lake_sync.sync_tables TO PUBLIC;

-- internal: key columns of the heap table (replica identity or PK)
CREATE FUNCTION lake_sync.key_columns(regclass)
 RETURNS text[]
 LANGUAGE sql STABLE
AS $$
    SELECT array_agg(a.attname::text ORDER BY k.ord)
    FROM pg_index i
    CROSS JOIN LATERAL unnest(i.indkey) WITH ORDINALITY AS k(attnum, ord)
    JOIN pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = k.attnum
    WHERE i.indrelid = $1 AND i.indisprimary
$$;

-- internal C function: one apply round for one table, returns rows applied
CREATE FUNCTION lake_sync.apply_changes(regclass, max_changes int DEFAULT 10000)
 RETURNS bigint
 LANGUAGE c STRICT
AS 'MODULE_PATHNAME', 'pg_lake_sync_apply_changes';

-- worker entry point (internal arg prevents SQL calls)
CREATE FUNCTION lake_sync.main_worker(internal)
 RETURNS internal
 LANGUAGE c
AS 'MODULE_PATHNAME', 'pg_lake_sync_main_worker';

-- A PROCEDURE: PostgreS'L refuses to create a logical slot in a transaction that has
-- already written, and pgoutput needs the publication to exist before the slot is
-- created. So the work is split into committed steps. COMMIT is not allowed inside a
-- block with an EXCEPTION clause, so there is no automatic cleanup: a failure after
-- step 1 leaves a row in INITIALIZING state; run lake_sync.drop_sync() to clean up.
-- Usage: CALL lake_sync.create_sync('public.orders' );
CREATE PROCEDURE lake_sync.create_sync(heap regclass)
 LANGUAGE plpgsql
AS $$
DECLARE
    v_schema text; v_name text; v_mirror text; v_mirror_oid oid;
    v_slot text; v_pub text; v_lsn pg_lsn; v_grantee oid;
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

    -- the router checks permissions on the mirror as well as on the heap, so give
    -- the mirror the same SELECT grantees as the heap (PUBLIC = grantee 0)
    FOR v_grantee IN
        SELECT DISTINCT a.grantee
        FROM pg_class c, aclexplode(c.relacl) a
        WHERE c.oid = heap AND a.privilege_type = 'SELECT' AND a.grantee <> c.relowner
    LOOP
        EXECUTE format('GRANT SELECT ON %I.%I TO %s', v_schema, v_mirror,
                       CASE WHEN v_grantee = 0 THEN 'PUBLIC' ELSE quote_ident(pg_get_userbyid(v_grantee)) END);
    END LOOP;

    UPDATE lake_sync.sync_tables
    SET mirror_table_oid = v_mirror_oid, sync_state = 'ACTIVE',
        last_sync_lsn = v_lsn, last_sync_time = now()
    WHERE heap_table_oid = heap;
    COMMIT;
END;
$$;

-- view shaped like the vendor doc
CREATE VIEW lake_sync.sync_status AS
SELECT n.nspname AS schema_name,
       c.relname AS table_name,
       s.sync_state,
       CASE WHEN s.last_sync_time IS NULL THEN NULL
            ELSE GREATEST(0, EXTRACT(EPOCH FROM (now() - s.last_sync_time)))::int END
            AS sync_lag_seconds,
       s.last_sync_lsn,
       pg_current_wal_lsn() AS current_wal_lsn,
       s.replication_slot_name,
       s.publication_name
FROM lake_sync.sync_tables s
JOIN pg_class c ON c.oid = s.heap_table_oid
JOIN pg_namespace n ON n.oid = c.relnamespace;
GRANT SELECT ON lake_sync.sync_status TO PUBLIC;

-- start the apply worker with the extension (stopped on DROP EXTENSION)
SELECT extension_base.register_worker('pg_lake_sync_main_worker', 'lake_sync.main_worker');
