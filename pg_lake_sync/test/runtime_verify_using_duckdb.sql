-- Runtime verification of USING duckdb column-store tables
-- (DuckDB 加速功能.md: 列存表 - data types, CTAS, LIKE, DML, DDL, COPY, pushdown).
-- Run against a database with pg_lake installed (CREATE EXTENSION pg_lake CASCADE)
-- and pg_lake_sync 1.15 preloaded:
--   psql -X -d <db> -f test/runtime_verify_using_duckdb.sql
-- Every "ok" column must be true.
\set ON_ERROR_STOP 1
\pset pager off

DROP TABLE IF EXISTS dk_types, dk_types2, dk_ctas, dk_like, dk_copy, dk_heap, dk_ddl CASCADE;

-- true when sql raises an error whose message contains pattern
CREATE FUNCTION pg_temp.raises(sql text, pattern text) RETURNS boolean LANGUAGE plpgsql AS $$
BEGIN
  EXECUTE sql;
  RETURN false;
EXCEPTION WHEN OTHERS THEN
  RAISE NOTICE 'expected error: %', SQLERRM;
  RETURN SQLERRM ILIKE '%' || pattern || '%';
END $$;

-- EXPLAIN text of a query, one string
CREATE FUNCTION pg_temp.plan(sql text) RETURNS text LANGUAGE plpgsql AS $$
DECLARE r text; acc text := '';
BEGIN
  FOR r IN EXECUTE 'EXPLAIN ' || sql LOOP acc := acc || r || E'\n'; END LOOP;
  RETURN acc;
END $$;

\echo '=== 1. CREATE TABLE ... USING duckdb becomes a pg_lake table, plain CREATE TABLE stays heap'
CREATE TABLE dk_types (
  id int, b bigint, n numeric(12,2), t text, ts timestamp, tz timestamptz,
  f bool, by bytea, j json, jb jsonb, u uuid, ia int[], ta text[]
) USING duckdb;
CREATE TABLE dk_heap (id int);
SELECT (SELECT relkind FROM pg_class WHERE oid = 'dk_types'::regclass) = 'f' AS ok_duckdb_is_lake_table,
       (SELECT relkind FROM pg_class WHERE oid = 'dk_heap'::regclass) = 'r' AS ok_plain_is_heap;

\echo '=== 2. documented data types round-trip'
INSERT INTO dk_types VALUES
  (1, 9000000000, 123.45, 'alpha', '2026-01-02 03:04:05', '2026-01-02 03:04:05+00', true,
   '\xdeadbeef', '{"k": 1}', '{"k": [1, 2]}', 'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11',
   ARRAY[1, 2, 3], ARRAY['x', 'y']),
  (2, NULL, -0.01, NULL, NULL, NULL, false, NULL, NULL, NULL, NULL, '{}', '{}');
SELECT b = 9000000000
   AND n = 123.45
   AND t = 'alpha'
   AND ts = '2026-01-02 03:04:05'::timestamp
   AND tz = '2026-01-02 03:04:05+00'::timestamptz
   AND f
   AND by = '\xdeadbeef'::bytea
   AND (j ->> 'k') = '1'
   AND jb = '{"k": [1, 2]}'::jsonb
   AND u = 'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11'::uuid
   AND ia = ARRAY[1, 2, 3]
   AND ta = ARRAY['x', 'y'] AS ok_roundtrip
  FROM dk_types WHERE id = 1;
SELECT n = -0.01 AND b IS NULL AND t IS NULL AND NOT f AS ok_nulls FROM dk_types WHERE id = 2;

\echo '=== 2b. remaining documented types: smallint, real, double, varchar(n), char(n), date, time, bigint[], numeric(p,s)[], varchar[]'
CREATE TABLE dk_types2 (
  s smallint, r real, d double precision, vc varchar(10), c char(3), dt date, tm time,
  ba bigint[], na numeric(10,2)[], va varchar[]
) USING duckdb;
INSERT INTO dk_types2 VALUES
  (7, 1.5, 2.25, 'abc', 'xy', '2026-12-16', '12:34:56',
   ARRAY[1, 9000000000], ARRAY[1.25, 2.5], ARRAY['p', 'q']);
-- char(n) is compared after rtrim(): the value is stored blank-padded,
-- and DuckDB treats bpchar as plain VARCHAR, so a pushed-down c = 'xy' does
-- not keep PostgreSQL's trailing-space semantics (known pg_lake_table
-- difference, printed below; synced tables avoid it because the router keeps
-- char(n) queries on the heap, see test/runtime_verify_routing_bpchar.sql).
SELECT s = 7 AND r = 1.5 AND d = 2.25 AND vc = 'abc' AND rtrim(c) = 'xy'
   AND dt = '2026-12-16'::date AND tm = '12:34:56'::time
   AND ba = ARRAY[1, 9000000000]::bigint[]
   AND na = ARRAY[1.25, 2.5]::numeric[]
   AND va = ARRAY['p', 'q']::varchar[] AS ok_roundtrip2
  FROM dk_types2;
SELECT pg_typeof(c)::text = 'character' AND octet_length(c) = 3 AS ok_char_type_padded FROM dk_types2;
\echo 'known difference: rows matching WHERE c = ''xy'' (PostgreSQL heap gives 1)'
SELECT count(*) AS known_gap_char_where_rows FROM dk_types2 WHERE c = 'xy';
\echo 'known difference: pushed-down c::text keeps the padding (PostgreSQL gives [xy])'
SELECT '[' || c::text || ']' AS known_gap_char_text FROM dk_types2;

\echo '=== 3. DML: INSERT, UPDATE, DELETE, TRUNCATE'
INSERT INTO dk_types (id, n, t) SELECT g, g, 'row' || g FROM generate_series(10, 19) g;
UPDATE dk_types SET t = 'updated' WHERE id BETWEEN 10 AND 14;
DELETE FROM dk_types WHERE id BETWEEN 15 AND 19;
SELECT count(*) = 7 AS ok_count,
       count(*) FILTER (WHERE t = 'updated') = 5 AS ok_update
  FROM dk_types;

\echo '=== 4. CTAS and LIKE'
CREATE TABLE dk_ctas USING duckdb AS SELECT id, n * 2 AS n2, t FROM dk_types WHERE id >= 10;
CREATE TABLE dk_like (LIKE dk_types) USING duckdb;
INSERT INTO dk_like SELECT * FROM dk_types;
SELECT (SELECT relkind FROM pg_class WHERE oid = 'dk_ctas'::regclass) = 'f' AS ok_ctas_lake,
       (SELECT count(*) FROM dk_ctas) = 5 AS ok_ctas_rows,
       (SELECT sum(n2) FROM dk_ctas) = 120 AS ok_ctas_values,
       (SELECT relkind FROM pg_class WHERE oid = 'dk_like'::regclass) = 'f' AS ok_like_lake,
       (SELECT count(*) FROM dk_like) = 7 AS ok_like_rows;

\echo '=== 5. DDL: ADD COLUMN DEFAULT, RENAME COLUMN, DROP COLUMN; ALTER COLUMN TYPE is rejected by pg_lake_table'
CREATE TABLE dk_ddl (id int, price numeric(12,2), note text) USING duckdb;
INSERT INTO dk_ddl VALUES (1, 10.5, 'a'), (2, 20.25, 'b');
ALTER TABLE dk_ddl ADD COLUMN qty int DEFAULT 3;
ALTER TABLE dk_ddl RENAME COLUMN note TO remark;
ALTER TABLE dk_ddl DROP COLUMN remark;
SELECT (SELECT sum(qty) FROM dk_ddl) = 6 AS ok_add_default,
       NOT EXISTS (SELECT 1 FROM pg_attribute WHERE attrelid = 'dk_ddl'::regclass
                    AND attname IN ('note', 'remark') AND NOT attisdropped) AS ok_rename_drop,
       pg_temp.raises('ALTER TABLE dk_ddl ALTER COLUMN price TYPE numeric(10,2)',
                      'not supported') AS ok_alter_type_rejected;

\echo '=== 6. COPY FROM STDIN'
CREATE TABLE dk_copy (id int, v text) USING duckdb;
COPY dk_copy FROM STDIN WITH (FORMAT csv);
1,one
2,two
3,three
\.
SELECT count(*) = 3 AND string_agg(v, ',' ORDER BY id) = 'one,two,three' AS ok_copy FROM dk_copy;

\echo '=== 7. query pushdown'
SELECT pg_temp.plan('SELECT t, count(*) FROM dk_types GROUP BY t') LIKE '%Query Pushdown%' AS ok_pushdown;

\echo '=== 8. TEMP and UNLOGGED USING duckdb are rejected'
SELECT pg_temp.raises('CREATE TEMP TABLE dk_tmp (id int) USING duckdb', '') AS ok_temp_rejected,
       pg_temp.raises('CREATE UNLOGGED TABLE dk_unl (id int) USING duckdb', '') AS ok_unlogged_rejected;

DROP TABLE dk_types, dk_types2, dk_ctas, dk_like, dk_copy, dk_heap, dk_ddl;
\echo '=== done'
