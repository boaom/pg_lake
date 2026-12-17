-- pg_lake_sync 1.16 -> 1.17: UPDATE / DELETE on column-store tables require
-- full query pushdown; DROP TABLE by roles that are not superusers
--
--   * lake_sync.column_store_tables lists the tables created with CREATE TABLE
--     ... USING duckdb (also LIKE and AS SELECT). The ProcessUtility hook adds
--     a row when such a table is created and, after every DROP, removes the
--     rows of tables that no longer exist. Tables created before 1.17 are not
--     listed (nothing tells them apart from USING iceberg tables), so they keep
--     pg_lake's behaviour.
--   * The planner hook rejects an UPDATE or DELETE on a listed table that
--     cannot be pushed down to DuckDB as a whole ("require full query
--     pushdown", DuckDB 加速功能.md 列存表 / Q3): one that reads a table that is
--     not a pg_lake table (e.g. a correlated subquery on a heap table), calls a
--     function or operator pg_lake cannot push down (e.g. a PL/pgSQL function),
--     or has a data-modifying WITH. Sync mirrors and USING iceberg tables are
--     not listed and not affected.
--   * lake_sync.on_sql_drop now runs as its owner. Before, DROP TABLE by a role
--     that is not a superuser failed in every database with pg_lake_sync
--     ("permission denied for table pending_creates"), since 1.9.
\echo Use "ALTER EXTENSION pg_lake_sync UPDATE TO '1.17'" to load this file. \quit

CREATE TABLE lake_sync.column_store_tables (
    relid      oid PRIMARY KEY,
    created_at timestamptz NOT NULL DEFAULT now()
);
GRANT SELECT ON lake_sync.column_store_tables TO PUBLIC;

-- the body only uses schema-qualified names
ALTER FUNCTION lake_sync.on_sql_drop() SECURITY DEFINER SET search_path = pg_catalog, pg_temp;
