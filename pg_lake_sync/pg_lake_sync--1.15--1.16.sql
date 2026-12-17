-- pg_lake_sync 1.15 -> 1.16: publish stored generated columns on PostgreSQL 18
--
--   * PostgreSQL 18 refuses UPDATE and DELETE on a table whose replica identity
--     contains a generated column that its publications do not publish
--     ("Replica identity must not contain unpublished generated columns").
--     create_sync sets REPLICA IDENTITY FULL on tables without a primary key,
--     so on PostgreSQL 18 such a table with a STORED generated column could no
--     longer be updated or deleted from once it was synced.
--   * On PostgreSQL 18 and later the shared publication is created with
--     publish_generated_columns = stored, and pool_prepare sets it on an
--     existing shared publication that lacks it. This upgrade sets it on the
--     publications of the extension that already exist: the shared ones
--     (lake_sync.slot_pool) and the per-table ones of tables synced before 1.15.
--   * Apply ignores the generated columns it receives and computes them from
--     the heap's expression, as before. Older servers are unchanged.
\echo Use "ALTER EXTENSION pg_lake_sync UPDATE TO '1.16'" to load this file. \quit

-- internal: on PostgreSQL 18 and later, make a publication of the extension
-- publish stored generated columns. A publication owned by someone else is
-- left as it is, with a warning.
CREATE FUNCTION lake_sync.publication_publish_gencols(pub text)
RETURNS void LANGUAGE plpgsql AS $f$
DECLARE
    v_gencols text;
BEGIN
    IF current_setting('server_version_num')::int < 180000 THEN
        RETURN;
    END IF;
    -- pubgencols exists only on PostgreSQL 18 and later
    EXECUTE 'SELECT pubgencols::text FROM pg_publication WHERE pubname = $1'
       INTO v_gencols USING pub;
    IF v_gencols IS NULL OR v_gencols = 's' THEN
        RETURN;
    END IF;
    BEGIN
        EXECUTE format('ALTER PUBLICATION %I SET (publish_generated_columns = stored)', pub);
    EXCEPTION WHEN insufficient_privilege THEN
        RAISE WARNING 'lake_sync: cannot set publish_generated_columns on publication %: %',
            pub, SQLERRM
            USING HINT = 'Run ALTER PUBLICATION ... SET (publish_generated_columns = stored) as its owner, '
                         'or UPDATE and DELETE on synced tables without a primary key that have '
                         'stored generated columns fail.';
    END;
END;
$f$;

-- internal: create the shared publication and its slot_pool row if missing.
-- Writes, so the slot is created by pool_ensure_slot after a COMMIT.
CREATE OR REPLACE FUNCTION lake_sync.pool_prepare()
RETURNS text LANGUAGE plpgsql AS $f$
DECLARE
    n record;
BEGIN
    PERFORM pg_advisory_xact_lock(lake_sync.pool_lock_key());
    SELECT * INTO n FROM lake_sync.pool_names();
    IF NOT EXISTS (SELECT 1 FROM pg_publication WHERE pubname = n.publication_name) THEN
        IF current_setting('server_version_num')::int >= 180000 THEN
            EXECUTE format('CREATE PUBLICATION %I WITH (publish_via_partition_root = true, '
                           'publish_generated_columns = stored)', n.publication_name);
        ELSE
            EXECUTE format('CREATE PUBLICATION %I WITH (publish_via_partition_root = true)',
                           n.publication_name);
        END IF;
    ELSE
        PERFORM lake_sync.publication_publish_gencols(n.publication_name);
    END IF;
    INSERT INTO lake_sync.slot_pool (slot_name, publication_name)
    VALUES (n.slot_name, n.publication_name)
    ON CONFLICT DO NOTHING;
    RETURN n.slot_name;
END;
$f$;

-- existing publications of the extension
DO $$
DECLARE
    p text;
BEGIN
    FOR p IN
        SELECT pubname FROM pg_publication
        WHERE pubname IN (SELECT publication_name FROM lake_sync.slot_pool
                          UNION
                          SELECT publication_name FROM lake_sync.sync_tables)
        ORDER BY pubname
    LOOP
        PERFORM lake_sync.publication_publish_gencols(p);
    END LOOP;
END $$;
