-- Runtime check (1.15): char(n) columns and routing.
-- The mirror stores char(n) values blank-padded, but DuckDB treats bpchar as
-- plain VARCHAR, so a pushed-down WHERE c = 'xy' matched 0 rows instead of 1.
-- The router now keeps a query on the heap when it references a char(n)
-- column (also a domain over char(n), an array of char(n), or the whole row)
-- of a synced table. Queries that only use other columns are still routed.
-- Needs a working Iceberg location and pgduck_server.
-- Run with: psql -X -v ON_ERROR_STOP=1 -f <this file>
\set ON_ERROR_STOP 1
SET client_min_messages = warning;
SET lake_sync.auto_routing_enabled = off;

DROP TABLE IF EXISTS bc_t CASCADE;
DROP DOMAIN IF EXISTS bc_code3;
CREATE DOMAIN bc_code3 AS char(3);
CREATE TABLE bc_t (id int PRIMARY KEY, c char(3), d bc_code3, ca char(2)[], v text);
INSERT INTO bc_t
SELECT g,
       (ARRAY['xy', 'abc', 'q'])[1 + g % 3],
       (ARRAY['xy', 'abc', 'q'])[1 + g % 3],
       ARRAY[(ARRAY['a', 'bb'])[1 + g % 2]]::char(2)[],
       (ARRAY['p', 'q'])[1 + g % 2]
  FROM generate_series(1, 30) g;
SELECT lake_sync.create_sync('bc_t'::regclass);
SELECT lake_sync.force_sync('bc_t'::regclass) AS synced;

CREATE FUNCTION pg_temp.plan(q text) RETURNS text LANGUAGE plpgsql AS $f$
DECLARE r text; s text := '';
BEGIN
  FOR r IN EXECUTE 'EXPLAIN (COSTS OFF) ' || q LOOP s := s || r || E'\n'; END LOOP;
  RETURN s;
END $f$;

\echo '=== 1. which queries are routed'
SET lake_sync.auto_routing_enabled = on;
SELECT pg_temp.plan($q$SELECT count(*) FROM bc_t WHERE c = 'xy'$q$) NOT LIKE '%Query Pushdown%' AS ok_char_where_on_heap,
       pg_temp.plan($q$SELECT count(*) FROM bc_t WHERE d = 'xy'$q$) NOT LIKE '%Query Pushdown%' AS ok_domain_on_heap,
       pg_temp.plan($q$SELECT ca FROM bc_t WHERE v = 'p'$q$) NOT LIKE '%Query Pushdown%' AS ok_char_array_on_heap,
       pg_temp.plan($q$SELECT * FROM bc_t WHERE v = 'p'$q$) NOT LIKE '%Query Pushdown%' AS ok_star_on_heap,
       pg_temp.plan($q$SELECT count(*) FROM bc_t t WHERE t IS NOT NULL$q$) NOT LIKE '%Query Pushdown%' AS ok_whole_row_on_heap;
SELECT pg_temp.plan($q$SELECT count(*) FROM bc_t WHERE v = 'p'$q$) LIKE '%Query Pushdown%' AS ok_other_col_routed,
       pg_temp.plan($q$SELECT count(*) FROM bc_t$q$) LIKE '%Query Pushdown%' AS ok_count_star_routed,
       pg_temp.plan($q$SELECT v, count(*) FROM bc_t GROUP BY v$q$) LIKE '%Query Pushdown%' AS ok_group_routed;

\echo '=== 2. results with routing on equal results on the heap'
SELECT count(*) AS r_eq FROM bc_t WHERE c = 'xy' \gset
SELECT string_agg(id::text, ',' ORDER BY id) AS r_in FROM bc_t WHERE c IN ('xy', 'q') \gset
SELECT count(*) AS r_lt FROM bc_t WHERE c < 'b' \gset
SELECT count(*) AS r_dom FROM bc_t WHERE d = 'xy' \gset
SELECT count(*) AS r_v FROM bc_t WHERE v = 'p' \gset
SET lake_sync.auto_routing_enabled = off;
SELECT count(*) AS h_eq FROM bc_t WHERE c = 'xy' \gset
SELECT string_agg(id::text, ',' ORDER BY id) AS h_in FROM bc_t WHERE c IN ('xy', 'q') \gset
SELECT count(*) AS h_lt FROM bc_t WHERE c < 'b' \gset
SELECT count(*) AS h_dom FROM bc_t WHERE d = 'xy' \gset
SELECT count(*) AS h_v FROM bc_t WHERE v = 'p' \gset
SELECT :r_eq = :h_eq AND :h_eq = 10 AS ok_eq,
       :'r_in' = :'h_in' AS ok_in,
       :r_lt = :h_lt AS ok_lt,
       :r_dom = :h_dom AND :h_dom = 10 AS ok_domain,
       :r_v = :h_v AND :h_v = 15 AS ok_other_col;

\echo '=== 3. after incremental changes'
UPDATE bc_t SET c = 'q', d = 'q' WHERE id <= 6;
DELETE FROM bc_t WHERE id IN (7, 8);
INSERT INTO bc_t VALUES (100, 'xy', 'xy', ARRAY['a']::char(2)[], 'p');
SELECT lake_sync.force_sync('bc_t'::regclass) AS synced;
SET lake_sync.auto_routing_enabled = on;
SELECT count(*) AS r_eq FROM bc_t WHERE c = 'xy' \gset
SELECT count(*) AS r_v FROM bc_t WHERE v = 'p' \gset
SET lake_sync.auto_routing_enabled = off;
SELECT count(*) AS h_eq FROM bc_t WHERE c = 'xy' \gset
SELECT count(*) AS h_v FROM bc_t WHERE v = 'p' \gset
SELECT :r_eq = :h_eq AS ok_eq_after_changes, :r_v = :h_v AS ok_other_col_after_changes;

SELECT lake_sync.drop_sync('bc_t'::regclass);
DROP TABLE bc_t;
DROP DOMAIN bc_code3;
\echo '=== done'
