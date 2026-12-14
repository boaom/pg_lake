\echo Use "ALTER EXTENSION pg_lake_sync UPDATE TO '1.6'" to load this file. \quit

-- 1.5 wrapped reset_sync in BEGIN..EXCEPTION, which forbids COMMIT inside reset_sync.
-- Remove the wrapper: a failing table now aborts the call, tables already rebuilt stay rebuilt.
CREATE OR REPLACE PROCEDURE lake_sync.rebuild_sync_tables(IN storage text DEFAULT 'all')
LANGUAGE plpgsql AS $p$
DECLARE
    v_type text; r record; v_cnt bigint; v_mirror text;
    n_ok int := 0; n_skip int := 0;
BEGIN
    v_type := CASE lower(storage)
                WHEN 'all' THEN NULL
                WHEN 'iceberg' THEN 'iceberg'
                WHEN 'duckdb' THEN 'duckdb'
                ELSE 'bad' END;
    IF v_type = 'bad' THEN
        RAISE EXCEPTION 'unknown mirror storage type %, expected duckdb, iceberg or all', storage;
    END IF;
    DROP TABLE IF EXISTS pg_temp.lake_sync_rebuild_result;
    CREATE TEMP TABLE lake_sync_rebuild_result(
        schema_name text, heap_table text, mirror_table text,
        mirror_type text, rows_imported bigint, status text);
    COMMIT;
    FOR r IN SELECT s.heap_table_oid, s.sync_state, s.mirror_storage_type, n.nspname, c.relname
             FROM lake_sync.sync_tables s
             JOIN pg_class c ON c.oid = s.heap_table_oid
             JOIN pg_namespace n ON n.oid = c.relnamespace
             WHERE v_type IS NULL OR s.mirror_storage_type = v_type
             ORDER BY s.heap_table_oid
    LOOP
        IF r.sync_state NOT IN ('ACTIVE','ERROR') THEN
            INSERT INTO pg_temp.lake_sync_rebuild_result
            VALUES (r.nspname, r.relname, NULL, r.mirror_storage_type, 0, 'skipped: state ' || r.sync_state);
            n_skip := n_skip + 1;
        ELSE
            RAISE NOTICE 'rebuilding %.%', r.nspname, r.relname;
            CALL lake_sync.reset_sync(r.heap_table_oid::regclass);
            SELECT mirror_table_oid::regclass::text INTO v_mirror FROM lake_sync.sync_tables WHERE heap_table_oid = r.heap_table_oid;
            EXECUTE format('SELECT count(*) FROM %s', v_mirror) INTO v_cnt;
            INSERT INTO pg_temp.lake_sync_rebuild_result
            VALUES (r.nspname, r.relname, v_mirror, r.mirror_storage_type, v_cnt, 'rebuilt');
            n_ok := n_ok + 1;
        END IF;
        COMMIT;
    END LOOP;
    RAISE NOTICE 'rebuild_sync_tables: % rebuilt, % skipped; run SELECT * FROM lake_sync.rebuild_sync_result()', n_ok, n_skip;
END;
$p$;
