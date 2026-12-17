-- Runtime check (1.14): tables without a primary key, synced with
-- REPLICA IDENTITY FULL, and unchanged TOAST values under FULL identity.
-- Needs a working Iceberg location (pg_lake_iceberg.default_location_prefix)
-- and pgduck_server. Run with: psql -X -v ON_ERROR_STOP=1 -f <this file>
\set ON_ERROR_STOP 1
SET lake_sync.auto_routing_enabled = off;

-- ---------------------------------------------------------------- no PK
DROP TABLE IF EXISTS nopk_t CASCADE;
CREATE TABLE nopk_t (a int, b text, c numeric(10,2));
INSERT INTO nopk_t SELECT g % 50, CASE WHEN g % 7 = 0 THEN NULL ELSE 'v' || (g % 13) END, g % 3
FROM generate_series(1, 600) g;          -- many duplicate rows and NULLs

SELECT lake_sync.create_sync('nopk_t');
SELECT relreplident AS replident_after_create FROM pg_class WHERE oid = 'nopk_t'::regclass;
SELECT lake_sync.key_columns('nopk_t') IS NULL AS full_row_identity;

-- incremental changes on duplicate rows
INSERT INTO nopk_t SELECT 1, 'v1', 1 FROM generate_series(1, 5);
INSERT INTO nopk_t VALUES (NULL, NULL, NULL), (NULL, NULL, NULL);
UPDATE nopk_t SET c = c + 100 WHERE a = 2;
UPDATE nopk_t SET b = 'changed' WHERE b IS NULL AND a < 10;
DELETE FROM nopk_t WHERE a = 3;
DELETE FROM nopk_t WHERE ctid IN (SELECT ctid FROM nopk_t WHERE a = 4 LIMIT 2);
DELETE FROM nopk_t WHERE a IS NULL AND b IS NULL AND ctid = (SELECT min(ctid) FROM nopk_t WHERE a IS NULL AND b IS NULL);
-- insert and delete the same row in one batch
INSERT INTO nopk_t VALUES (999, 'tmp', 0);
DELETE FROM nopk_t WHERE a = 999;

SELECT lake_sync.force_sync('nopk_t');
SELECT 'nopk' AS t,
       (SELECT count(*) FROM nopk_t) AS heap_rows,
       (SELECT count(*) FROM nopk_t_duckdb_sync) AS mirror_rows,
       (SELECT count(*) FROM (SELECT * FROM nopk_t EXCEPT ALL SELECT * FROM nopk_t_duckdb_sync) x) AS heap_minus_mirror,
       (SELECT count(*) FROM (SELECT * FROM nopk_t_duckdb_sync EXCEPT ALL SELECT * FROM nopk_t) x) AS mirror_minus_heap;

-- ---------------------------------------------- no PK + TOAST column
DROP TABLE IF EXISTS nopk_toast CASCADE;
CREATE TABLE nopk_toast (id int, tag text, big text);
INSERT INTO nopk_toast
SELECT g, 't' || g, (SELECT string_agg(md5(g::text || ':' || x), '') FROM generate_series(1, 400) x)
FROM generate_series(1, 20) g;
SELECT lake_sync.create_sync('nopk_toast');
UPDATE nopk_toast SET tag = 'upd' WHERE id <= 10;     -- big is unchanged TOAST
SELECT lake_sync.force_sync('nopk_toast');
SELECT 'nopk_toast' AS t,
       (SELECT count(*) FROM (SELECT * FROM nopk_toast EXCEPT ALL SELECT * FROM nopk_toast_duckdb_sync) x) AS heap_minus_mirror,
       (SELECT count(*) FROM (SELECT * FROM nopk_toast_duckdb_sync EXCEPT ALL SELECT * FROM nopk_toast) x) AS mirror_minus_heap,
       (SELECT count(*) FROM nopk_toast_duckdb_sync WHERE tag = 'upd' AND length(big) = 12800) AS upd_rows_with_big;

-- ------------------------------- PK + REPLICA IDENTITY FULL + TOAST
DROP TABLE IF EXISTS pk_full_toast CASCADE;
CREATE TABLE pk_full_toast (id int PRIMARY KEY, tag text, big text);
ALTER TABLE pk_full_toast REPLICA IDENTITY FULL;
INSERT INTO pk_full_toast
SELECT g, 't' || g, (SELECT string_agg(md5(g::text || '/' || x), '') FROM generate_series(1, 400) x)
FROM generate_series(1, 20) g;
SELECT lake_sync.create_sync('pk_full_toast');
UPDATE pk_full_toast SET tag = 'upd' WHERE id <= 10;
UPDATE pk_full_toast SET id = id + 1000 WHERE id = 20;
DELETE FROM pk_full_toast WHERE id = 19;
SELECT lake_sync.force_sync('pk_full_toast');
SELECT 'pk_full_toast' AS t,
       (SELECT count(*) FROM (SELECT * FROM pk_full_toast EXCEPT ALL SELECT * FROM pk_full_toast_duckdb_sync) x) AS heap_minus_mirror,
       (SELECT count(*) FROM (SELECT * FROM pk_full_toast_duckdb_sync EXCEPT ALL SELECT * FROM pk_full_toast) x) AS mirror_minus_heap;

-- ------------------------------------------ reset_sync on a no-PK table
INSERT INTO nopk_t SELECT 7, 'after', 7 FROM generate_series(1, 3);
SELECT lake_sync.reset_sync('nopk_t');
INSERT INTO nopk_t VALUES (7, 'after', 7);
SELECT lake_sync.force_sync('nopk_t');
SELECT 'nopk_after_reset' AS t,
       (SELECT count(*) FROM (SELECT * FROM nopk_t EXCEPT ALL SELECT * FROM nopk_t_duckdb_sync) x) AS heap_minus_mirror,
       (SELECT count(*) FROM (SELECT * FROM nopk_t_duckdb_sync EXCEPT ALL SELECT * FROM nopk_t) x) AS mirror_minus_heap;

SELECT table_name, sync_state FROM lake_sync.sync_status
WHERE table_name IN ('nopk_t', 'nopk_toast', 'pk_full_toast') ORDER BY 1;

SELECT lake_sync.drop_sync('nopk_t');
SELECT lake_sync.drop_sync('nopk_toast');
SELECT lake_sync.drop_sync('pk_full_toast');
DROP TABLE nopk_t, nopk_toast, pk_full_toast;
