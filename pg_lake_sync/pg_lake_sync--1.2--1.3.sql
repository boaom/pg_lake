-- pg_lake_sync 1.2 -> 1.3
-- Adds lake_sync.get_sync_lag() and lake_sync.rebuild_sync_tables().

-- Replication lag of one synced table, same basis as lake_sync.sync_status
-- (now() - last_sync_time). NULL when the table is not synced or has never synced.
CREATE FUNCTION lake_sync.get_sync_lag(heap oid)
 RETURNS interval
 LANGUAGE sql
 STABLE
AS $$
    SELECT CASE WHEN s.last_sync_time IS NULL THEN NULL
                ELSE GREATEST(interval '0', now() - s.last_sync_time) END
    FROM lake_sync.sync_tables s
    WHERE s.heap_table_oid = heap
$$;
GRANT EXECUTE ON FUNCTION lake_sync.get_sync_lag(oid) TO PUBLIC;

-- Rebuild every synced table of one mirror storage type via reset_sync.
-- A PROCEDURE (not a function as in the vendor doc) because reset_sync commits.
-- Each table is committed separately: if one fails, tables already rebuilt stay rebuilt.
-- 'duckdb' is accepted as an alias of 'iceberg' (this build stores mirrors as Iceberg).
-- Only ACTIVE and ERROR tables are rebuilt; PAUSED and INITIALIZING ones are skipped
-- (reset_sync would silently turn a PAUSED table ACTIVE, and an INITIALIZING one has no mirror yet).
-- Usage: CALL lake_sync.rebuild_sync_tables('duckdb');
CREATE PROCEDURE lake_sync.rebuild_sync_tables(storage text DEFAULT 'all')
 LANGUAGE plpgsql
AS $$
DECLARE
    v_type text;
    r record;
    n_ok int := 0; n_skip int := 0;
BEGIN
    v_type := CASE lower(storage)
                WHEN 'all' THEN NULL
                WHEN 'iceberg' THEN 'iceberg'
                WHEN 'duckdb' THEN 'iceberg'
                ELSE 'bad' END;
    IF v_type = 'bad' THEN
        RAISE EXCEPTION 'unknown mirror storage type %, expected duckdb, iceberg or all', storage;
    END IF;
    COMMIT;
    FOR r IN SELECT heap_table_oid, sync_state FROM lake_sync.sync_tables
             WHERE v_type IS NULL OR mirror_storage_type = v_type
             ORDER BY heap_table_oid
    LOOP
        IF r.sync_state NOT IN ('ACTIVE','ERROR') THEN
            RAISE NOTICE 'skipping % (state %); only ACTIVE and ERROR tables are rebuilt', r.heap_table_oid::regclass, r.sync_state;
            n_skip := n_skip + 1;
        ELSE
            CALL lake_sync.reset_sync(r.heap_table_oid::regclass);
            n_ok := n_ok + 1;
        END IF;
    END LOOP;
    RAISE NOTICE 'rebuild_sync_tables: % rebuilt, % skipped', n_ok, n_skip;
END;
$$;
