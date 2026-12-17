-- Runtime verification of USING duckdb column-store tables
-- (DuckDB 加速功能.md: 列存表 - data types, CTAS, LIKE, DML, DDL, COPY, pushdown).
-- Run against a database with pg_lake installed (CREATE EXTENSION pg_lake CASCADE)
-- and pg_lake_sync 1.17 preloaded (sections 9 and 10 need 1.17), as a superuser:
--   psql -X -d <db> -f test/runtime_verify_using_duckdb.sql
-- Every "ok" column must be true.
\set ON_ERROR_STOP 1
\pset pager off

DROP TABLE IF EXISTS dk_types, dk_types2, dk_ctas, dk_like, dk_copy, dk_heap, dk_ddl,
  dk_q3, dk_q3_heap, dk_q3_ice CASCADE;
DROP FUNCTION IF EXISTS dk_q3_double(int);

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

\echo '=== 5. DDL: ADD COLUMN DEFAULT, RENAME COLUMN, DROP COLUMN, ALTER COLUMN TYPE'
-- ALTER COLUMN TYPE follows the Iceberg type promotion rules (pg_lake_table):
-- int -> bigint, real -> double, numeric(P,S) -> numeric(P',S) with P' > P.
-- The documented ALTER COLUMN price TYPE numeric(10,2) widens the column, so
-- it must succeed; narrowing must be rejected.
CREATE TABLE dk_ddl (id int, price numeric(8,2), note text) USING duckdb;
INSERT INTO dk_ddl VALUES (1, 10.5, 'a'), (2, 20.25, 'b');
ALTER TABLE dk_ddl ADD COLUMN qty int DEFAULT 3;
ALTER TABLE dk_ddl RENAME COLUMN note TO remark;
ALTER TABLE dk_ddl DROP COLUMN remark;
ALTER TABLE dk_ddl ALTER COLUMN price TYPE numeric(10,2);
ALTER TABLE dk_ddl ALTER COLUMN id TYPE bigint;
SELECT (SELECT sum(qty) FROM dk_ddl) = 6 AS ok_add_default,
       NOT EXISTS (SELECT 1 FROM pg_attribute WHERE attrelid = 'dk_ddl'::regclass
                    AND attname IN ('note', 'remark') AND NOT attisdropped) AS ok_rename_drop,
       (SELECT string_agg(attname || ' ' || format_type(atttypid, atttypmod), ',' ORDER BY attnum)
          FROM pg_attribute WHERE attrelid = 'dk_ddl'::regclass AND attnum > 0 AND NOT attisdropped)
         = 'id bigint,price numeric(10,2),qty integer' AS ok_alter_type_widen,
       (SELECT sum(price) FROM dk_ddl) = 30.75 AS ok_alter_type_values,
       pg_temp.raises('ALTER TABLE dk_ddl ALTER COLUMN price TYPE numeric(9,2)',
                      'not supported') AS ok_alter_type_narrow_rejected;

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

\echo '=== 9. UPDATE / DELETE on a column-store table require full query pushdown (1.17, Q3)'
-- DuckDB 加速功能.md 列存表 "UPDATE / DELETE 的限制" and Q3: a correlated subquery on a
-- heap table, a PL/pgSQL function and a data-modifying WITH are rejected; plain
-- expressions, parameters, now() and other pg_lake tables still work. USING
-- iceberg tables are not column-store tables and keep pg_lake's behaviour.
CREATE TABLE dk_q3 (id int, v int) USING duckdb;
CREATE TABLE dk_q3_heap (id int, v int);
CREATE TABLE dk_q3_ice (id int, v int) USING iceberg;
INSERT INTO dk_q3 VALUES (1, 1), (2, 2);
INSERT INTO dk_q3_heap VALUES (1, 10);
INSERT INTO dk_q3_ice VALUES (1, 1);
CREATE FUNCTION dk_q3_double(int) RETURNS int LANGUAGE plpgsql AS 'BEGIN RETURN $1 * 2; END';
SELECT EXISTS (SELECT 1 FROM lake_sync.column_store_tables WHERE relid = 'dk_q3'::regclass) AS ok_registered,
       EXISTS (SELECT 1 FROM lake_sync.column_store_tables WHERE relid = 'dk_ctas'::regclass)
         AND EXISTS (SELECT 1 FROM lake_sync.column_store_tables WHERE relid = 'dk_like'::regclass) AS ok_ctas_like_registered,
       NOT EXISTS (SELECT 1 FROM lake_sync.column_store_tables WHERE relid = 'dk_q3_ice'::regclass) AS ok_iceberg_not_registered;
SELECT pg_temp.raises('UPDATE dk_q3 SET v = (SELECT h.v FROM dk_q3_heap h WHERE h.id = dk_q3.id)',
                      'require full query pushdown') AS ok_q3_heap_subquery,
       pg_temp.raises('UPDATE dk_q3 SET v = dk_q3_double(v)',
                      'require full query pushdown') AS ok_q3_plpgsql_function,
       pg_temp.raises('DELETE FROM dk_q3 WHERE id IN (SELECT id FROM dk_q3_heap)',
                      'require full query pushdown') AS ok_q3_delete_heap_subquery,
       pg_temp.raises('WITH x AS (UPDATE dk_q3_heap SET v = v RETURNING id) UPDATE dk_q3 SET v = 0 WHERE id IN (SELECT id FROM x)',
                      'require full query pushdown') AS ok_q3_modifying_cte,
       pg_temp.raises('WITH x AS (DELETE FROM dk_q3 WHERE id = 99 RETURNING id) SELECT count(*) FROM x',
                      'require full query pushdown') AS ok_q3_dml_in_with;
-- still allowed
UPDATE dk_q3 SET v = v + 1 WHERE id = 1;
UPDATE dk_q3 SET v = v + extract(day FROM now())::int * 0 WHERE id = 2;
PREPARE dk_q3_upd(int, int) AS UPDATE dk_q3 SET v = $1 WHERE id = $2;
EXECUTE dk_q3_upd(5, 2);
DEALLOCATE dk_q3_upd;
DO $$ DECLARE n int := 7; BEGIN UPDATE dk_q3 SET v = n WHERE id = 1; END $$;
UPDATE dk_q3 SET v = dk_q3_ice.v + 100 FROM dk_q3_ice WHERE dk_q3_ice.id = dk_q3.id;
UPDATE dk_q3_ice SET v = (SELECT h.v FROM dk_q3_heap h WHERE h.id = dk_q3_ice.id);
UPDATE dk_q3_heap SET v = dk_q3_double(v);
SELECT (SELECT string_agg(id || ':' || v, ',' ORDER BY id) FROM dk_q3) = '1:101,2:5' AS ok_pushdownable_dml,
       (SELECT v FROM dk_q3_ice WHERE id = 1) = 10 AS ok_iceberg_unchanged_behaviour,
       (SELECT v FROM dk_q3_heap WHERE id = 1) = 20 AS ok_heap_unaffected;

\echo '=== 10. registry rows go with DROP; DROP TABLE by a role that is not a superuser (1.17)'
SELECT 'dk_q3'::regclass::oid AS dk_q3_oid \gset
DROP TABLE dk_q3;
SELECT NOT EXISTS (SELECT 1 FROM lake_sync.column_store_tables WHERE relid = :dk_q3_oid) AS ok_registry_row_dropped;
DROP ROLE IF EXISTS dk_plain_user;
CREATE ROLE dk_plain_user;
GRANT CREATE, USAGE ON SCHEMA public TO dk_plain_user;
SET ROLE dk_plain_user;
CREATE TABLE dk_user_heap (id int);
DROP TABLE dk_user_heap;
RESET ROLE;
SELECT to_regclass('dk_user_heap') IS NULL AS ok_nonsuperuser_drop;
REVOKE CREATE, USAGE ON SCHEMA public FROM dk_plain_user;
DROP ROLE dk_plain_user;

DROP TABLE dk_types, dk_types2, dk_ctas, dk_like, dk_copy, dk_heap, dk_ddl, dk_q3_heap, dk_q3_ice;
DROP FUNCTION dk_q3_double(int);
SELECT count(*) = 0 AS ok_registry_empty FROM lake_sync.column_store_tables;
\echo '=== done'
