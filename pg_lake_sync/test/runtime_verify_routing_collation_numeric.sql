-- Runtime check (1.15): text collation and changed column types in routing.
-- DuckDB compares and sorts text bytewise (like COLLATE "C"), and pg_lake
-- stores unbounded numeric (and numeric(p,s) with a large p) as double
-- precision on the mirror. Before the fix, a routed ORDER BY t, t < 'b' or
-- min(t) under a non-C database collation returned other rows/order than the
-- heap, and routed numeric values came back rounded.
-- The router now keeps a statement on the heap when it uses a non-C collation
-- for an ordering-dependent operation (<, <=, >, >=, ORDER BY, window ORDER BY,
-- min/max, GREATEST/LEAST, row comparisons, ILIKE / ~*) anywhere in the tree,
-- or references a column whose mirror type differs from the heap type.
-- Equality, IN, GROUP BY and COLLATE "C" ordering are still routed.
-- In a database whose collation is C the collation cases may be routed; the
-- results must still equal the heap results.
-- Needs a working Iceberg location and pgduck_server.
-- Run with: psql -X -v ON_ERROR_STOP=1 -f <this file>
\set ON_ERROR_STOP 1
SET client_min_messages = warning;
SET lake_sync.auto_routing_enabled = off;

DROP TABLE IF EXISTS cn_t CASCADE;
CREATE TABLE cn_t (id int PRIMARY KEY, t text, vc varchar(10), n numeric,
                   n2 numeric(10,2), n3 numeric(40,10), j jsonb);
INSERT INTO cn_t VALUES
  (1, 'a',  'a',  1.123456789012345678901, 1.25, 1.0123456789, '{"a":1}'),
  (2, 'B',  'B',  2,  2.5,  123456789012345678901234567890.5, '{}'),
  (3, '_x', '_x', 3,  3.75, 3, '[]'),
  (4, 'Z',  'Z',  4,  4,    4, '1'),
  (5, 'b',  'b',  123456789012345678901234567890, 5, 5, 'null');
INSERT INTO cn_t
SELECT g, (ARRAY['a', 'B', '_x', 'Z', 'b', 'A', 'aa'])[1 + g % 7],
       (ARRAY['a', 'B', '_x', 'Z', 'b', 'A', 'aa'])[1 + g % 7],
       g + 0.000000000000000001 * g, g / 4.0, g / 3.0, jsonb_build_object('g', g)
  FROM generate_series(6, 40) g;
SELECT lake_sync.create_sync('cn_t'::regclass);
SELECT lake_sync.force_sync('cn_t'::regclass) AS synced;

\echo '=== mirror column types (information)'
SELECT h.attname, format_type(h.atttypid, h.atttypmod) AS heap_type,
       format_type(m.atttypid, m.atttypmod) AS mirror_type
  FROM pg_attribute h JOIN pg_attribute m ON m.attname = h.attname
 WHERE h.attrelid = 'cn_t'::regclass AND m.attrelid = 'cn_t_duckdb_sync'::regclass
   AND h.attnum > 0 AND NOT h.attisdropped AND NOT m.attisdropped
 ORDER BY h.attnum;

CREATE FUNCTION pg_temp.routed(q text) RETURNS boolean LANGUAGE plpgsql AS $f$
DECLARE r text; s text := '';
BEGIN
  FOR r IN EXECUTE 'EXPLAIN (COSTS OFF) ' || q LOOP s := s || r; END LOOP;
  RETURN s LIKE '%Query Pushdown%';
END $f$;
CREATE FUNCTION pg_temp.res(q text) RETURNS text LANGUAGE plpgsql AS $f$
DECLARE s text;
BEGIN
  EXECUTE 'SELECT string_agg(x::text, ''|'') FROM (' || q || ') x' INTO s;
  RETURN s;
END $f$;

-- kind: yes = must be routed, no = must stay on the heap,
-- coll = stays on the heap unless the database collation is C,
-- col:<name> = routed only when that column has the same type on the mirror
CREATE TEMP TABLE qs (ord serial, label text, kind text, q text, expect_routed boolean);
INSERT INTO qs (label, kind, q) VALUES
 ('count(*)',                    'yes', 'SELECT count(*) FROM cn_t'),
 ('ORDER BY id',                 'yes', 'SELECT id FROM cn_t ORDER BY id'),
 ('t = ''a''',                   'yes', 'SELECT id FROM cn_t WHERE t = ''a'' ORDER BY id'),
 ('t IN (...)',                  'yes', 'SELECT id FROM cn_t WHERE t IN (''a'', ''Z'') ORDER BY id'),
 ('t <> ''a''',                  'yes', 'SELECT count(*) FROM cn_t WHERE t <> ''a'''),
 ('ORDER BY t COLLATE "C"',      'yes', 'SELECT id FROM cn_t ORDER BY t COLLATE "C", id'),
 ('t COLLATE "C" < ''b''',      'yes', 'SELECT id FROM cn_t WHERE t COLLATE "C" < ''b'' ORDER BY id'),
 ('GROUP BY t',                  'yes', 'SELECT t, count(*) FROM cn_t GROUP BY t ORDER BY count(*), t COLLATE "C"'),
 ('varchar =',                   'yes', 'SELECT id FROM cn_t WHERE vc = ''B'' ORDER BY id'),
 ('numeric(10,2)',               'yes', 'SELECT id, n2 FROM cn_t ORDER BY id'),
 ('sum(n2)',                     'yes', 'SELECT sum(n2) FROM cn_t'),
 ('jsonb',                       'yes', 'SELECT id, j FROM cn_t ORDER BY id'),
 ('sum(id) WHERE id > 1',        'yes', 'SELECT sum(id) FROM cn_t WHERE id > 1'),
 ('ORDER BY t',                  'coll', 'SELECT id FROM cn_t ORDER BY t, id'),
 ('ORDER BY vc DESC',            'coll', 'SELECT id FROM cn_t ORDER BY vc DESC, id'),
 ('t < ''b''',                   'coll', 'SELECT id FROM cn_t WHERE t < ''b'' ORDER BY id'),
 ('t BETWEEN',                   'coll', 'SELECT id FROM cn_t WHERE t BETWEEN ''A'' AND ''b'' ORDER BY id'),
 ('min/max(t)',                  'coll', 'SELECT min(t), max(t) FROM cn_t'),
 ('subquery, outer ORDER BY t',  'coll', 'SELECT * FROM (SELECT id, t FROM cn_t) s ORDER BY t, id'),
 ('CTE, outer t > ''a''',        'coll', 'WITH c AS (SELECT id, t FROM cn_t) SELECT id FROM c WHERE t > ''a'' ORDER BY id'),
 ('GREATEST(t)',                 'coll', 'SELECT greatest(t, ''c'') FROM cn_t ORDER BY id'),
 ('row comparison',              'coll', 'SELECT id FROM cn_t WHERE (t, id) > (''a'', 0) ORDER BY id'),
 ('t ILIKE',                     'coll', 'SELECT id FROM cn_t WHERE t ILIKE ''b'' ORDER BY id'),
 ('window ORDER BY t',           'coll', 'SELECT id, row_number() OVER (ORDER BY t, id) FROM cn_t ORDER BY id'),
 ('string_agg ORDER BY t',       'coll', 'SELECT string_agg(t, '','' ORDER BY t) FROM cn_t'),
 ('unbounded numeric',           'col:n', 'SELECT id, n FROM cn_t ORDER BY id'),
 ('sum(unbounded numeric)',      'col:n', 'SELECT sum(n) FROM cn_t'),
 ('numeric(40,10)',              'col:n3', 'SELECT id, n3 FROM cn_t ORDER BY id'),
 ('SELECT *',                    'col:n', 'SELECT * FROM cn_t ORDER BY id');

UPDATE qs SET expect_routed = CASE
    WHEN kind = 'yes' THEN true
    WHEN kind = 'no' THEN false
    -- in a C database pg_lake's own pushdown rules decide, so do not check the decision
    WHEN kind = 'coll' THEN CASE WHEN (SELECT datlocprovider = 'c' AND datcollate IN ('C', 'POSIX')
                                         FROM pg_database WHERE datname = current_database())
                                 THEN NULL ELSE false END
    ELSE (SELECT h.atttypid = m.atttypid
            FROM pg_attribute h JOIN pg_attribute m ON m.attname = h.attname
           WHERE h.attrelid = 'cn_t'::regclass AND m.attrelid = 'cn_t_duckdb_sync'::regclass
             AND h.attname = substr(kind, 5))
  END;

CREATE FUNCTION pg_temp.check()
RETURNS TABLE (label text, routed boolean, ok_decision boolean, ok_same_as_heap boolean)
LANGUAGE plpgsql AS $f$
DECLARE qr record; on_res text; off_res text;
BEGIN
  FOR qr IN SELECT * FROM qs ORDER BY ord LOOP
    PERFORM set_config('lake_sync.auto_routing_enabled', 'on', true);
    routed := pg_temp.routed(qr.q);
    on_res := pg_temp.res(qr.q);
    PERFORM set_config('lake_sync.auto_routing_enabled', 'off', true);
    off_res := pg_temp.res(qr.q);
    label := qr.label;
    ok_decision := qr.expect_routed IS NULL OR routed = qr.expect_routed;
    ok_same_as_heap := on_res IS NOT DISTINCT FROM off_res;
    RETURN NEXT;
  END LOOP;
END $f$;

\echo '=== 1. full copy: queries whose decision or result is wrong (expect none)'
CREATE TEMP TABLE c1 AS SELECT * FROM pg_temp.check();
SELECT label, routed, ok_decision, ok_same_as_heap FROM c1 WHERE NOT (ok_decision AND ok_same_as_heap);
SELECT bool_and(ok_decision) AS ok_decisions, bool_and(ok_same_as_heap) AS ok_results,
       count(*) = (SELECT count(*) FROM qs) AS ok_all_checked,
       count(*) FILTER (WHERE routed) > 0 AS ok_some_routed
  FROM c1;

\echo '=== 2. after incremental changes'
UPDATE cn_t SET t = 'aa', vc = 'Aa', n = n + 0.000000000000000001 WHERE id <= 3;
UPDATE cn_t SET n3 = n3 + 0.0000000001, n2 = n2 + 0.01 WHERE id BETWEEN 10 AND 15;
DELETE FROM cn_t WHERE id IN (4, 20);
INSERT INTO cn_t VALUES (100, '_A', '_A', 0.1000000000000000000001, 9.99, 99999999999999999999999999999.1234567891, '{"x":true}');
SELECT lake_sync.force_sync('cn_t'::regclass) AS synced;
CREATE TEMP TABLE c2 AS SELECT * FROM pg_temp.check();
SELECT label, routed, ok_decision, ok_same_as_heap FROM c2 WHERE NOT (ok_decision AND ok_same_as_heap);
SELECT bool_and(ok_decision) AS ok_decisions_after_changes,
       bool_and(ok_same_as_heap) AS ok_results_after_changes
  FROM c2;

SELECT lake_sync.drop_sync('cn_t'::regclass);
DROP TABLE cn_t;
\echo '=== done'
