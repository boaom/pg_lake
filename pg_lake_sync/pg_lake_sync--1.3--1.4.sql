-- pg_lake_sync 1.3 -> 1.4: align interface and messages with the DuckDB acceleration guide
\echo Use "ALTER EXTENSION pg_lake_sync UPDATE TO '1.4'" to load this file. \quit

-- (c) default mirror storage type is duckdb
ALTER TABLE lake_sync.sync_tables ALTER COLUMN mirror_storage_type SET DEFAULT 'duckdb';

-- (f) iceberg_table_oid compatibility column
ALTER TABLE lake_sync.sync_tables ADD COLUMN iceberg_table_oid oid GENERATED ALWAYS AS (mirror_table_oid) STORED;

-- (a) sync_status columns and order
DROP VIEW lake_sync.sync_status;
CREATE VIEW lake_sync.sync_status AS
SELECT n.nspname AS schema_name,
       c.relname AS table_name,
       s.sync_state,
       s.last_sync_lsn,
       pg_current_wal_lsn() AS current_wal_lsn,
       s.last_sync_time,
       CASE WHEN s.last_sync_time IS NULL THEN NULL::integer
            ELSE GREATEST(0::numeric, EXTRACT(epoch FROM now() - s.last_sync_time))::integer END AS sync_lag_seconds,
       s.created_at,
       s.replication_slot_name,
       s.publication_name
FROM lake_sync.sync_tables s
JOIN pg_class c ON c.oid = s.heap_table_oid
JOIN pg_namespace n ON n.oid = c.relnamespace;
GRANT SELECT ON lake_sync.sync_status TO PUBLIC;

-- (b) NOTICE messages
CREATE OR REPLACE FUNCTION lake_sync.pause_sync(heap regclass)
RETURNS void LANGUAGE plpgsql AS $f$
BEGIN
    UPDATE lake_sync.sync_tables SET sync_state = 'PAUSED'
    WHERE heap_table_oid = heap AND sync_state IN ('ACTIVE','ERROR');
    IF NOT FOUND THEN
        RAISE EXCEPTION 'table % is not synced or not pausable', heap;
    END IF;
    RAISE NOTICE 'Sync paused for table with OID %', heap::oid;
END;
$f$;

CREATE OR REPLACE FUNCTION lake_sync.resume_sync(heap regclass)
RETURNS void LANGUAGE plpgsql AS $f$
BEGIN
    UPDATE lake_sync.sync_tables SET sync_state = 'ACTIVE', error_message = NULL
    WHERE heap_table_oid = heap AND sync_state IN ('PAUSED','ERROR');
    IF NOT FOUND THEN
        RAISE EXCEPTION 'table % is not paused or in error', heap;
    END IF;
    RAISE NOTICE 'Sync resumed for table with OID %', heap::oid;
END;
$f$;

CREATE OR REPLACE PROCEDURE lake_sync.reset_sync(IN heap regclass)
LANGUAGE plpgsql AS $p$
DECLARE
    r lake_sync.sync_tables%ROWTYPE; v_lsn pg_lsn; v_mirror text;
BEGIN
    SELECT * INTO r FROM lake_sync.sync_tables WHERE heap_table_oid = heap;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'table % is not synced', heap;
    END IF;
    COMMIT;
    IF EXISTS (SELECT 1 FROM pg_replication_slots WHERE slot_name = r.replication_slot_name) THEN
        PERFORM pg_drop_replication_slot(r.replication_slot_name);
    END IF;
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
    RAISE NOTICE 'Sync reset completed for table with OID %', heap::oid;
END;
$p$;

-- (c)(d)(e) create_sync with mirror_storage, relation checks and spec-style duplicate message
DROP PROCEDURE lake_sync.create_sync(regclass);
CREATE PROCEDURE lake_sync.create_sync(IN heap regclass, IN mirror_storage text DEFAULT 'duckdb')
LANGUAGE plpgsql AS $p$
DECLARE
    v_schema text; v_name text; v_mirror text; v_mirror_oid oid;
    v_slot text; v_pub text; v_lsn pg_lsn; v_persist "char"; v_ispart bool; v_kind "char";
BEGIN
    IF lower(mirror_storage) NOT IN ('duckdb','iceberg') THEN
        RAISE EXCEPTION 'unknown mirror storage %, expected duckdb or iceberg', mirror_storage;
    END IF;
    SELECT c.relpersistence, c.relispartition, c.relkind, n.nspname, c.relname
      INTO v_persist, v_ispart, v_kind, v_schema, v_name
    FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace WHERE c.oid = heap;
    v_mirror := v_name || '_duckdb_sync';
    IF EXISTS (SELECT 1 FROM lake_sync.sync_tables WHERE heap_table_oid = heap)
       OR to_regclass(format('%I.%I', v_schema, v_mirror)) IS NOT NULL THEN
        RAISE EXCEPTION 'mirror table %.% already exists', v_schema, v_mirror;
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

-- (g) rebuild_sync_tables result set, via a temp-table-free approach: a function returning the spec columns
CREATE OR REPLACE FUNCTION lake_sync.rebuild_sync_result(storage text DEFAULT 'all')
RETURNS TABLE(schema_name text, heap_table text, mirror_table text, mirror_type text, rows_imported bigint, status text)
LANGUAGE plpgsql AS $f$
DECLARE
    v_type text; r record; v_cnt bigint;
BEGIN
    v_type := CASE lower(storage) WHEN 'all' THEN NULL WHEN 'iceberg' THEN 'iceberg' WHEN 'duckdb' THEN 'duckdb' ELSE 'bad' END;
    IF v_type = 'bad' THEN
        RAISE EXCEPTION 'unknown mirror storage type %, expected duckdb, iceberg or all', storage;
    END IF;
    FOR r IN SELECT s.heap_table_oid, s.mirror_table_oid, s.mirror_storage_type, s.sync_state, n.nspname, c.relname
             FROM lake_sync.sync_tables s JOIN pg_class c ON c.oid = s.heap_table_oid
             JOIN pg_namespace n ON n.oid = c.relnamespace
             WHERE v_type IS NULL OR s.mirror_storage_type = v_type ORDER BY s.heap_table_oid
    LOOP
        schema_name := r.nspname; heap_table := r.relname;
        mirror_table := r.mirror_table_oid::regclass::text; mirror_type := r.mirror_storage_type;
        IF r.sync_state IN ('ACTIVE','ERROR') THEN
            EXECUTE format('SELECT count(*) FROM %s', r.mirror_table_oid::regclass) INTO v_cnt;
            rows_imported := v_cnt; status := 'ready (call rebuild_sync_tables to re-import)';
        ELSE
            rows_imported := 0; status := 'skipped: state ' || r.sync_state;
        END IF;
        RETURN NEXT;
    END LOOP;
END;
$f$;
