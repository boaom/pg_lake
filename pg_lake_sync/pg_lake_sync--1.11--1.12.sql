-- pg_lake_sync 1.11 -> 1.12: align with the DuckDB acceleration guide
--   G3: lake_sync.force_sync returns boolean (true on success) instead of void
--   G2: pg_catalog.sync_status view (the guide's monitoring SQL uses this name)
\echo Use "ALTER EXTENSION pg_lake_sync UPDATE TO '1.12'" to load this file. \quit

-- G3: CREATE OR REPLACE cannot change a return type, so drop and recreate.
-- Nothing else in the extension depends on this function; the task worker calls
-- force_sync_proc, not force_sync. No explicit grants existed (default PUBLIC EXECUTE).
DROP FUNCTION lake_sync.force_sync(regclass, integer);

CREATE FUNCTION lake_sync.force_sync(heap regclass, max_rounds int DEFAULT 1000)
RETURNS boolean LANGUAGE plpgsql AS $f$
BEGIN
    -- run_task raises on any failure, so reaching RETURN means the task finished.
    -- Hitting max_rounds is not an error: force_sync_proc only emits a NOTICE then.
    PERFORM lake_sync.run_task('force', heap, max_rounds::text);
    RETURN true;
END;
$f$;

-- G2: a view in pg_catalog. Creating objects there is refused unless
-- allow_system_table_mods is on; the extension script runs as superuser (the
-- extension is not trusted), so SET LOCAL is allowed. It lasts until the end of the
-- CREATE/ALTER EXTENSION transaction, so switch it off again right after.
-- The view is an extension member: DROP EXTENSION removes it, and pg_dump does not
-- dump it separately.
-- NOTE: it depends on lake_sync.sync_status. A later upgrade that does
-- DROP VIEW lake_sync.sync_status must drop and recreate this view as well.
SET LOCAL allow_system_table_mods = on;
CREATE VIEW pg_catalog.sync_status AS
    SELECT * FROM lake_sync.sync_status;
GRANT SELECT ON pg_catalog.sync_status TO PUBLIC;
SET LOCAL allow_system_table_mods = off;
