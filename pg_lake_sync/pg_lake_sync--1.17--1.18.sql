-- pg_lake_sync 1.17 -> 1.18: column-store tables created before 1.17, exact
-- numeric and char(n) on column-store tables
--
--   * lake_sync.register_column_store(regclass) lists an existing pg_lake
--     Iceberg table in lake_sync.column_store_tables, so UPDATE and DELETE on
--     it require full query pushdown (1.17). Tables created with USING duckdb
--     before 1.17 cannot be told apart from USING iceberg tables, so an
--     administrator registers them once. lake_sync.unregister_column_store
--     removes a table from the list. Sync mirrors cannot be registered. Both
--     are for superusers; GRANT EXECUTE to delegate them.
--   * The library (not this script) creates unbounded numeric columns of new
--     USING duckdb tables as numeric(P,S) (pg_lake_table.unbounded_numeric_
--     default_precision / _scale, 38 and 9 by default) instead of double
--     precision, and char(n) columns as varchar(n), also for LIKE, AS SELECT
--     and ADD COLUMN. lake_sync.column_store_exact_numeric and
--     lake_sync.column_store_char_as_varchar turn this off. Existing tables
--     keep their column types.
\echo Use "ALTER EXTENSION pg_lake_sync UPDATE TO '1.18'" to load this file. \quit

-- relcache invalidation, so every backend rereads the registry for the table
CREATE FUNCTION lake_sync.column_store_invalidate(rel oid) RETURNS void
LANGUAGE C STRICT AS 'MODULE_PATHNAME', 'lake_sync_column_store_invalidate';
REVOKE ALL ON FUNCTION lake_sync.column_store_invalidate(oid) FROM PUBLIC;

CREATE FUNCTION lake_sync.register_column_store(rel regclass) RETURNS boolean
LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_catalog.pg_foreign_table ft
                   JOIN pg_catalog.pg_foreign_server s ON s.oid = ft.ftserver
                   WHERE ft.ftrelid = rel::oid AND s.srvname = 'pg_lake_iceberg') THEN
        RAISE EXCEPTION 'table % is not a pg_lake Iceberg table', rel
            USING HINT = 'Only tables created with CREATE TABLE ... USING duckdb (or USING iceberg) can be registered.';
    END IF;
    IF EXISTS (SELECT 1 FROM lake_sync.sync_tables WHERE mirror_table_oid = rel::oid) THEN
        RAISE EXCEPTION 'table % is the mirror of a synced table and cannot be registered', rel;
    END IF;
    INSERT INTO lake_sync.column_store_tables (relid) VALUES (rel::oid)
        ON CONFLICT (relid) DO NOTHING;
    IF NOT FOUND THEN
        RETURN false;     -- already listed
    END IF;
    PERFORM lake_sync.column_store_invalidate(rel::oid);
    RETURN true;
END
$$;
REVOKE ALL ON FUNCTION lake_sync.register_column_store(regclass) FROM PUBLIC;

CREATE FUNCTION lake_sync.unregister_column_store(rel regclass) RETURNS boolean
LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $$
BEGIN
    DELETE FROM lake_sync.column_store_tables WHERE relid = rel::oid;
    IF NOT FOUND THEN
        RETURN false;     -- was not listed
    END IF;
    PERFORM lake_sync.column_store_invalidate(rel::oid);
    RETURN true;
END
$$;
REVOKE ALL ON FUNCTION lake_sync.unregister_column_store(regclass) FROM PUBLIC;
