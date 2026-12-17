-- Runtime check: pg_lake_engine.enable_duckdb_features (PGC_POSTMASTER).
--
-- When it is off, _PG_init forces pg_lake_table.enable_full_query_pushdown off,
-- so neither routed sync tables nor USING duckdb tables use Query Pushdown; the
-- results stay the same. Back on (after a restart), pushdown returns.
--
-- Needs restarts, so it runs in three phases; the server setting is changed
-- between them (test servers only):
--   psql -X -v ON_ERROR_STOP=1 -v phase=setup -d <db> -f test/runtime_verify_enable_duckdb_features.sql
--   ALTER SYSTEM SET pg_lake_engine.enable_duckdb_features = off;  -- then restart
--   psql -X -v ON_ERROR_STOP=1 -v phase=off   -d <db> -f test/runtime_verify_enable_duckdb_features.sql
--   ALTER SYSTEM RESET pg_lake_engine.enable_duckdb_features;      -- then restart
--   psql -X -v ON_ERROR_STOP=1 -v phase=on    -d <db> -f test/runtime_verify_enable_duckdb_features.sql
-- Run in an empty scratch database where pg_lake is installed. Each phase ends
-- with 'phase <name>: PASS'.
\set ON_ERROR_STOP 1
\pset pager off

\if :{?phase}
\else
\echo 'runtime_verify_enable_duckdb_features: set -v phase=setup, off or on'
\quit
\endif

CREATE FUNCTION pg_temp.plan(sql text) RETURNS text LANGUAGE plpgsql AS $$
DECLARE r text; acc text := '';
BEGIN
    FOR r IN EXECUTE 'EXPLAIN (COSTS OFF) ' || sql LOOP acc := acc || r || E'\n'; END LOOP;
    RETURN acc;
END $$;

-- pushed: expected Query Pushdown or not; results must match the heap / expected values
CREATE FUNCTION pg_temp.check(pushed boolean, label text) RETURNS void LANGUAGE plpgsql AS $$
DECLARE p_sync text; p_col text; c bigint; s bigint;
BEGIN
    p_sync := pg_temp.plan('SELECT count(*), sum(v) FROM ef_sync');
    p_col := pg_temp.plan('SELECT count(*), sum(v) FROM ef_col');
    IF (p_sync LIKE '%Query Pushdown%') IS DISTINCT FROM pushed THEN
        RAISE EXCEPTION '%: sync table plan, expected pushdown %:%', label, pushed, E'\n' || p_sync;
    END IF;
    IF (p_col LIKE '%Query Pushdown%') IS DISTINCT FROM pushed THEN
        RAISE EXCEPTION '%: USING duckdb plan, expected pushdown %:%', label, pushed, E'\n' || p_col;
    END IF;
    SELECT count(*), sum(v) INTO c, s FROM ef_sync;
    IF c <> 200 OR s <> 20100 THEN
        RAISE EXCEPTION '%: ef_sync returned %, % (expected 200, 20100)', label, c, s;
    END IF;
    SELECT count(*), sum(v) INTO c, s FROM ef_col;
    IF c <> 200 OR s <> 20100 THEN
        RAISE EXCEPTION '%: ef_col returned %, % (expected 200, 20100)', label, c, s;
    END IF;
    RAISE NOTICE '%: pushdown = %, results correct', label, pushed;
END $$;

SELECT :'phase' = 'setup' AS is_setup, :'phase' = 'off' AS is_off, :'phase' = 'on' AS is_on \gset

\if :is_setup
DO $$ BEGIN
    IF current_setting('pg_lake_engine.enable_duckdb_features')::boolean IS NOT TRUE THEN
        RAISE EXCEPTION 'setup expects enable_duckdb_features = on';
    END IF;
END $$;
CREATE TABLE ef_sync (id int PRIMARY KEY, v int);
INSERT INTO ef_sync SELECT g, g FROM generate_series(1, 200) g;
SELECT lake_sync.create_sync('ef_sync');
SELECT lake_sync.force_sync('ef_sync') AS forced;
CREATE TABLE ef_col (id int, v int) USING duckdb;
INSERT INTO ef_col SELECT g, g FROM generate_series(1, 200) g;
SET lake_sync.auto_routing_enabled = on;
SELECT pg_temp.check(true, 'enable_duckdb_features = on (before)');
\echo 'phase setup: PASS'
\endif

\if :is_off
SET lake_sync.auto_routing_enabled = on;
DO $$ BEGIN
    IF current_setting('pg_lake_engine.enable_duckdb_features')::boolean IS NOT FALSE THEN
        RAISE EXCEPTION 'phase off expects enable_duckdb_features = off (restart after ALTER SYSTEM)';
    END IF;
    IF current_setting('pg_lake_table.enable_full_query_pushdown')::boolean IS NOT FALSE THEN
        RAISE EXCEPTION 'enable_full_query_pushdown is % with enable_duckdb_features = off',
            current_setting('pg_lake_table.enable_full_query_pushdown');
    END IF;
    RAISE NOTICE 'enable_duckdb_features = off forces enable_full_query_pushdown = off';
END $$;
SELECT pg_temp.check(false, 'enable_duckdb_features = off');
\echo 'phase off: PASS'
\endif

\if :is_on
SET lake_sync.auto_routing_enabled = on;
DO $$ BEGIN
    IF current_setting('pg_lake_engine.enable_duckdb_features')::boolean IS NOT TRUE
       OR current_setting('pg_lake_table.enable_full_query_pushdown')::boolean IS NOT TRUE THEN
        RAISE EXCEPTION 'phase on expects both settings on (restart after ALTER SYSTEM RESET)';
    END IF;
END $$;
SELECT pg_temp.check(true, 'enable_duckdb_features = on (after)');
\echo 'phase on: PASS'
\endif
