\echo Use "ALTER EXTENSION pg_lake_sync UPDATE TO '1.5'" to load this file. \quit

-- rebuild_sync_tables keeps procedure form (internal COMMITs in reset_sync).
-- Fixes: 'duckdb' no longer aliased to 'iceberg'; per-table results are written to
-- the session temp table lake_sync_rebuild_result, read back by rebuild_sync_result().
DROP FUNCTION IF EXISTS lake_sync.rebuild_sync_result(text);
DROP PROCEDURE lake_sync.rebuild_sync_tables(text);

CREATE PROCEDURE lake_sync.rebuild_sync_tables(IN storage text DEFAULT 'all')
LANGUAGE plpgsql AS $p$
DECLARE
    v_type text; r record; v_cnt bigint; v_status text;
    n_ok int := 0; n_skip int := 0; n_err int := 0;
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
            BEGIN
                CALL lake_sync.reset_sync(r.heap_table_oid::regclass);
                SELECT mirror_table_oid::regclass::text INTO v_status FROM lake_sync.sync_tables WHERE heap_table_oid = r.heap_table_oid;
                EXECUTE format('SELECT count(*) FROM %s', v_status) INTO v_cnt;
                INSERT INTO pg_temp.lake_sync_rebuild_result
                VALUES (r.nspname, r.relname, v_status, r.mirror_storage_type, v_cnt, 'rebuilt');
                n_ok := n_ok + 1;
            EXCEPTION WHEN OTHERS THEN
                INSERT INTO pg_temp.lake_sync_rebuild_result
                VALUES (r.nspname, r.relname, NULL, r.mirror_storage_type, 0, 'error: ' || SQLERRM);
                n_err := n_err + 1;
            END;
        END IF;
    END LOOP;
    RAISE NOTICE 'rebuild_sync_tables: % rebuilt, % skipped, % failed; run SELECT * FROM lake_sync.rebuild_sync_result()', n_ok, n_skip, n_err;
END;
$p$;

CREATE FUNCTION lake_sync.rebuild_sync_result()
RETURNS TABLE(schema_name text, heap_table text, mirror_table text, mirror_type text, rows_imported bigint, status text)
LANGUAGE plpgsql AS $f$
BEGIN
    IF to_regclass('pg_temp.lake_sync_rebuild_result') IS NULL THEN
        RAISE EXCEPTION 'no rebuild result in this session; call lake_sync.rebuild_sync_tables first';
    END IF;
    RETURN QUERY SELECT t.schema_name, t.heap_table, t.mirror_table, t.mirror_type, t.rows_imported, t.status
                 FROM pg_temp.lake_sync_rebuild_result t;
END;
$f$;
