-- pg_lake_sync 1.6 -> 1.7: SELECT-callable API (create/reset/force/rebuild) and CREATE TABLE ... USING sync
\echo Use "ALTER EXTENSION pg_lake_sync UPDATE TO '1.7'" to load this file. \quit

-- Outcome of a short-lived task worker, read back by the waiting caller.
CREATE TABLE lake_sync.task_results (
    task_id     bigint PRIMARY KEY,
    ok          boolean NOT NULL,
    message     text,
    finished_at timestamptz NOT NULL DEFAULT now()
);
-- the task worker runs as the calling user
GRANT SELECT, INSERT, DELETE ON lake_sync.task_results TO PUBLIC;

-- Tables created with CREATE TABLE ... USING sync, waiting for the sync worker.
CREATE TABLE lake_sync.pending_creates (
    heap_table_oid oid PRIMARY KEY,
    mirror_storage text NOT NULL DEFAULT 'duckdb',
    userid         oid NOT NULL,
    queued_at      timestamptz NOT NULL DEFAULT now(),
    error_message  text
);
GRANT SELECT ON lake_sync.pending_creates TO PUBLIC;

-- internal: run create / reset / force in a short-lived background worker and wait for it
CREATE FUNCTION lake_sync.run_task(op text, heap regclass, arg text DEFAULT '')
 RETURNS void
 LANGUAGE c STRICT
AS 'MODULE_PATHNAME', 'pg_lake_sync_run_task';

-- The procedures COMMIT internally, so they cannot be called from SELECT.
-- Keep them under *_proc names (executed by the task worker) and expose functions.
ALTER PROCEDURE lake_sync.create_sync(regclass, text) RENAME TO create_sync_proc;
ALTER PROCEDURE lake_sync.reset_sync(regclass) RENAME TO reset_sync_proc;
ALTER PROCEDURE lake_sync.force_sync(regclass, integer, bigint) RENAME TO force_sync_proc;

CREATE FUNCTION lake_sync.create_sync(heap regclass, mirror_storage text DEFAULT 'duckdb')
RETURNS void LANGUAGE plpgsql AS $f$
BEGIN
    IF lower(mirror_storage) NOT IN ('duckdb','iceberg') THEN
        RAISE EXCEPTION 'unknown mirror storage %, expected duckdb or iceberg', mirror_storage;
    END IF;
    PERFORM lake_sync.run_task('create', heap, lower(mirror_storage));
END;
$f$;

CREATE FUNCTION lake_sync.reset_sync(heap regclass)
RETURNS void LANGUAGE plpgsql AS $f$
BEGIN
    PERFORM lake_sync.run_task('reset', heap);
END;
$f$;

CREATE FUNCTION lake_sync.force_sync(heap regclass, max_rounds int DEFAULT 1000)
RETURNS void LANGUAGE plpgsql AS $f$
BEGIN
    PERFORM lake_sync.run_task('force', heap, max_rounds::text);
END;
$f$;

-- rebuild_sync_tables: a function returning the result set directly. Each table is
-- reset by its own task worker, so one failing table no longer aborts the others.
DROP PROCEDURE IF EXISTS lake_sync.rebuild_sync_tables(text);
DROP FUNCTION IF EXISTS lake_sync.rebuild_sync_result();
DROP FUNCTION IF EXISTS lake_sync.rebuild_sync_result(text);

CREATE FUNCTION lake_sync.rebuild_sync_tables(storage text DEFAULT 'all')
RETURNS TABLE(schema_name text, heap_table text, mirror_table text, mirror_type text, rows_imported bigint, status text)
LANGUAGE plpgsql AS $f$
DECLARE
    v_type text; r record;
BEGIN
    v_type := CASE lower(storage)
                WHEN 'all' THEN NULL
                WHEN 'iceberg' THEN 'iceberg'
                WHEN 'duckdb' THEN 'duckdb'
                ELSE 'bad' END;
    IF v_type = 'bad' THEN
        RAISE EXCEPTION 'unknown mirror storage type %, expected duckdb, iceberg or all', storage;
    END IF;
    FOR r IN SELECT s.heap_table_oid, s.sync_state, s.mirror_storage_type, n.nspname, c.relname
             FROM lake_sync.sync_tables s
             JOIN pg_class c ON c.oid = s.heap_table_oid
             JOIN pg_namespace n ON n.oid = c.relnamespace
             WHERE v_type IS NULL OR s.mirror_storage_type = v_type
             ORDER BY s.heap_table_oid
    LOOP
        schema_name := r.nspname; heap_table := r.relname; mirror_type := r.mirror_storage_type;
        mirror_table := NULL; rows_imported := 0;
        IF r.sync_state NOT IN ('ACTIVE','ERROR') THEN
            status := 'skipped: state ' || r.sync_state;
        ELSE
            BEGIN
                PERFORM lake_sync.run_task('reset', r.heap_table_oid::regclass);
                SELECT st.mirror_table_oid::regclass::text INTO mirror_table
                FROM lake_sync.sync_tables st WHERE st.heap_table_oid = r.heap_table_oid;
                EXECUTE format('SELECT count(*) FROM %s', mirror_table) INTO rows_imported;
                status := 'rebuilt';
            EXCEPTION WHEN OTHERS THEN
                mirror_table := NULL; rows_imported := 0;
                status := 'error: ' || SQLERRM;
            END;
        END IF;
        RETURN NEXT;
    END LOOP;
END;
$f$;
