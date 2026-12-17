-- Runtime check (1.15): incremental apply keeps column typmods.
-- Before the fix the apply SQL cast every value with format_type_be(), which
-- drops the typmod: ::character is char(1), so an incremental 'fghij' reached
-- the mirror as 'f', and a later DELETE on a char(n) key did not match it
-- (found by test/runtime_verify_b_items.sql B1). The casts now use
-- format_type_with_typemod().
-- Needs a working Iceberg location and pgduck_server.
-- Run with: psql -X -v ON_ERROR_STOP=1 -f <this file>
\set ON_ERROR_STOP 1
SET client_min_messages = warning;
SET lake_sync.auto_routing_enabled = off;

DROP TABLE IF EXISTS tm_t CASCADE;
CREATE TABLE tm_t (
  c char(5) PRIMARY KEY, v int, vc varchar(3), n numeric(6,2), ts timestamp(0),
  ca char(3)[], g char(4) GENERATED ALWAYS AS (left(vc, 2)) STORED
);
INSERT INTO tm_t (c, v, vc, n, ts, ca) VALUES
  ('abcde', 1, 'abc', 1.25, '2026-12-16 10:00:00', ARRAY['ab', 'abc']),
  ('xy', 2, 'x', 2.5, '2026-12-16 11:00:00', ARRAY['x']);
SELECT lake_sync.create_sync('tm_t'::regclass);

CREATE FUNCTION pg_temp.same() RETURNS boolean LANGUAGE sql AS $f$
  SELECT (SELECT count(*) FROM tm_t) = (SELECT count(*) FROM tm_t_duckdb_sync)
     AND NOT EXISTS (SELECT c::text, octet_length(c), v, vc, n, ts, ca::text, g::text FROM tm_t
                     EXCEPT ALL
                     SELECT c::text, octet_length(c), v, vc, n, ts, ca::text, g::text FROM tm_t_duckdb_sync)
     AND NOT EXISTS (SELECT c::text, octet_length(c), v, vc, n, ts, ca::text, g::text FROM tm_t_duckdb_sync
                     EXCEPT ALL
                     SELECT c::text, octet_length(c), v, vc, n, ts, ca::text, g::text FROM tm_t)
$f$;

\echo '=== 1. full copy'
SELECT lake_sync.force_sync('tm_t'::regclass) AS synced;
SELECT pg_temp.same() AS ok_full_copy;

\echo '=== 2. incremental INSERT and UPDATE keep char(n), varchar(n), numeric(p,s), timestamp(0), char(n)[]'
INSERT INTO tm_t (c, v, vc, n, ts, ca) VALUES
  ('fghij', 3, 'def', 3.75, '2026-12-16 12:00:00', ARRAY['def', 'd']),
  ('z', 4, 'zz', 4.00, '2026-12-16 13:00:00', ARRAY['zzz']);
UPDATE tm_t SET v = 20, ca = ARRAY['upd'] WHERE c = 'abcde';
SELECT lake_sync.force_sync('tm_t'::regclass) AS synced;
SELECT pg_temp.same() AS ok_incremental,
       (SELECT c::text FROM tm_t_duckdb_sync WHERE v = 3) = 'fghij' AS ok_char_not_truncated;

\echo '=== 3. DELETE and UPDATE by a char(n) key'
DELETE FROM tm_t WHERE c = 'fghij';
UPDATE tm_t SET vc = 'q' WHERE c = 'z';
UPDATE tm_t SET c = 'k' WHERE c = 'xy';
SELECT lake_sync.force_sync('tm_t'::regclass) AS synced;
SELECT pg_temp.same() AS ok_key_changes,
       (SELECT count(*) FROM tm_t_duckdb_sync) = 3 AS ok_row_count;

SELECT lake_sync.drop_sync('tm_t'::regclass);
DROP TABLE tm_t;
\echo '=== done'
