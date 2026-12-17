-- Runtime verification: routing a heap table that had a column dropped before
-- create_sync. The mirror is created without the dropped column, so heap and
-- mirror number their columns differently (heap id=1 a=3 b=4, mirror id=1 a=2 b=3).
-- The router must renumber the query's columns by name before swapping the
-- relation (this crashed the backend with signal 11 before the fix, see
-- runtime_verify_b_items.sql B4). Queries it cannot renumber safely (whole-row
-- reference, explicit JOIN, column aliases) stay on the heap.
-- Run against a database with pg_lake_sync 1.15 and a running sync worker:
--   psql -X -d <db> -f test/runtime_verify_routing_dropped_column.sql
-- Every "ok" column must be true.
\set ON_ERROR_STOP 1
\pset pager off

DROP TABLE IF EXISTS rd_t CASCADE;

-- order-independent digest of a query's result
CREATE FUNCTION pg_temp.digest(q text) RETURNS text LANGUAGE plpgsql AS $$
DECLARE r text;
BEGIN
  EXECUTE format('SELECT md5(coalesce(string_agg(t::text, ''|'' ORDER BY t::text), '''')) FROM (%s) t', q) INTO r;
  RETURN r;
END $$;

-- same result with routing on and off
CREATE FUNCTION pg_temp.same(q text) RETURNS boolean LANGUAGE plpgsql AS $$
DECLARE a text; b text;
BEGIN
  PERFORM set_config('lake_sync.auto_routing_enabled', 'on', true);
  a := pg_temp.digest(q);
  PERFORM set_config('lake_sync.auto_routing_enabled', 'off', true);
  b := pg_temp.digest(q);
  RETURN a = b;
END $$;

-- EXPLAIN text with routing on
CREATE FUNCTION pg_temp.plan(q text) RETURNS text LANGUAGE plpgsql AS $$
DECLARE r text; acc text := '';
BEGIN
  PERFORM set_config('lake_sync.auto_routing_enabled', 'on', true);
  FOR r IN EXECUTE 'EXPLAIN (COSTS OFF) ' || q LOOP acc := acc || r || E'\n'; END LOOP;
  RETURN acc;
END $$;

CREATE TABLE rd_t (id int PRIMARY KEY, dropme text, a text, b int);
INSERT INTO rd_t VALUES (1, 'x1', 'a1', 10), (2, 'x2', 'a2', 20), (3, 'x3', 'a3', 30);
ALTER TABLE rd_t DROP COLUMN dropme;
SELECT lake_sync.create_sync('rd_t'::regclass);
INSERT INTO rd_t VALUES (4, 'a4', 40);
SELECT lake_sync.force_sync('rd_t'::regclass) AS ok_force_sync;

\echo '=== 0. heap and mirror number their columns differently'
SELECT (SELECT attnum FROM pg_attribute WHERE attrelid = 'rd_t'::regclass AND attname = 'b') = 4
   AND (SELECT attnum FROM pg_attribute WHERE attrelid = 'rd_t_duckdb_sync'::regclass AND attname = 'b') = 3
       AS ok_numbering_differs;

\echo '=== 1. renumbered queries are routed to the mirror and return the heap result'
SELECT pg_temp.plan('SELECT * FROM rd_t WHERE id > 0') LIKE '%Query Pushdown%' AS ok_star_routed,
       pg_temp.plan('SELECT id, b FROM rd_t WHERE b > 0') LIKE '%Query Pushdown%' AS ok_cols_routed,
       pg_temp.plan('SELECT x.id, y.b FROM rd_t x, rd_t y WHERE x.id = y.id AND x.b > 10') LIKE '%Query Pushdown%' AS ok_selfjoin_routed;
SELECT pg_temp.same('SELECT * FROM rd_t WHERE id > 0') AS ok_star,
       pg_temp.same('SELECT id, b FROM rd_t WHERE b > 0') AS ok_b,
       pg_temp.same('SELECT id, a FROM rd_t WHERE id > 0') AS ok_a,
       pg_temp.same('SELECT sum(b) AS s, string_agg(a, '','' ORDER BY a) AS l FROM rd_t') AS ok_agg,
       pg_temp.same('SELECT id, (SELECT max(b) FROM rd_t i WHERE i.b <= o.b) AS c FROM rd_t o WHERE o.b > 0') AS ok_correlated,
       pg_temp.same('SELECT x.id, y.b FROM rd_t x, rd_t y WHERE x.id = y.id AND x.b > 10') AS ok_selfjoin;

\echo '=== 2. queries that cannot be renumbered stay on the heap (no crash, same result)'
SELECT pg_temp.plan('SELECT rd_t FROM rd_t WHERE b > 0') NOT LIKE '%Query Pushdown%' AS ok_wholerow_heap,
       pg_temp.plan('SELECT x.id, y.b FROM rd_t x JOIN rd_t y ON x.id = y.id WHERE x.b > 10') NOT LIKE '%Query Pushdown%' AS ok_join_heap,
       pg_temp.plan('SELECT q.i FROM rd_t AS q(i, aa, bb) WHERE bb > 0') NOT LIKE '%Query Pushdown%' AS ok_alias_heap;
SELECT pg_temp.same('SELECT rd_t FROM rd_t WHERE b > 0') AS ok_wholerow,
       pg_temp.same('SELECT x.id, y.b FROM rd_t x JOIN rd_t y ON x.id = y.id WHERE x.b > 10') AS ok_join,
       pg_temp.same('SELECT q.i, q.bb FROM rd_t AS q(i, aa, bb) WHERE bb > 0') AS ok_alias;

\echo '=== 3. incremental changes after the drop still reach the right mirror columns'
UPDATE rd_t SET b = b + 1, a = a || '!' WHERE id <= 2;
DELETE FROM rd_t WHERE id = 3;
SELECT lake_sync.force_sync('rd_t'::regclass) AS ok_force_sync;
SELECT pg_temp.same('SELECT * FROM rd_t') AS ok_after_changes;

SELECT lake_sync.drop_sync('rd_t'::regclass);
DROP TABLE rd_t;
\echo '=== done'
