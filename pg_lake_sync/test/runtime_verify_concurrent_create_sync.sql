-- Concurrent writers during create_sync (import consistency, 1.14).
--
-- Two dblink sessions keep writing to a primary-key table and a table without a
-- primary key while create_sync runs on both. create_sync takes a SHARE lock after
-- creating the slot and records pg_current_wal_insert_lsn() as last_sync_lsn, so
-- every change must land either in the full copy or in the slot, never both and
-- never neither. After force_sync, heap and mirror must match row for row
-- (EXCEPT ALL in both directions, so duplicate counts matter).
--
-- Run:   psql -X -v ON_ERROR_STOP=1 -d <db> -f test/runtime_verify_concurrent_create_sync.sql
-- Needs: superuser (dblink over the local socket without a password),
--        pg_lake_sync 1.14+, wal_level = logical, pgduck_server running.

\set ON_ERROR_STOP on
SET client_min_messages = warning;
CREATE EXTENSION IF NOT EXISTS dblink;

-- Clean up leftovers from an earlier run.
DO $$
DECLARE r record;
BEGIN
  FOR r IN SELECT heap_table_oid::regclass AS t
             FROM lake_sync.sync_tables
            WHERE heap_table_oid IN (to_regclass('public.conc_pk')::oid,
                                     to_regclass('public.conc_nopk')::oid)
  LOOP
    PERFORM lake_sync.drop_sync(r.t);
  END LOOP;
END $$;
DROP FOREIGN TABLE IF EXISTS public.conc_pk_duckdb_sync, public.conc_nopk_duckdb_sync;
DROP TABLE IF EXISTS public.conc_pk, public.conc_nopk;

-- Seed data.
CREATE TABLE public.conc_pk (id int PRIMARY KEY, v int NOT NULL, note text);
INSERT INTO public.conc_pk SELECT g, g, 'seed' FROM generate_series(1, 1000) g;

CREATE TABLE public.conc_nopk (a int, b text);   -- no primary key, duplicates and NULLs
INSERT INTO public.conc_nopk
SELECT g % 200, CASE WHEN g % 7 = 0 THEN NULL ELSE 'seed' END
  FROM generate_series(1, 1000) g;

SELECT format('dbname=%s host=%s port=%s user=%s',
              current_database(),
              split_part(current_setting('unix_socket_directories'), ',', 1),
              current_setting('port'),
              current_user) AS connstr \gset

SELECT dblink_connect('w_pk', :'connstr');
SELECT dblink_connect('w_nopk', :'connstr');

-- Writer 1: inserts, updates, deletes and primary-key changes, one commit each.
SELECT dblink_send_query('w_pk', $q$
DO $d$
BEGIN
  FOR i IN 1..400 LOOP
    INSERT INTO public.conc_pk VALUES (1000 + i, i, 'w');
    IF i % 4 = 0 THEN
      UPDATE public.conc_pk SET v = v + 1, note = 'u' WHERE id = i;
    END IF;
    IF i % 10 = 0 THEN
      DELETE FROM public.conc_pk WHERE id = 500 + i;
    END IF;
    IF i % 25 = 0 THEN
      UPDATE public.conc_pk SET id = id + 100000 WHERE id = 1000 + i;
    END IF;
    COMMIT;
    PERFORM pg_sleep(0.005);
  END LOOP;
END $d$
$q$);

-- Writer 2: duplicate rows, NULLs, single-copy updates and deletes by ctid.
SELECT dblink_send_query('w_nopk', $q$
DO $d$
BEGIN
  FOR i IN 1..400 LOOP
    INSERT INTO public.conc_nopk VALUES (i % 50, 'w'), (i % 50, NULL);
    IF i % 5 = 0 THEN
      UPDATE public.conc_nopk SET b = 'u' || i
       WHERE ctid = (SELECT ctid FROM public.conc_nopk WHERE a = i % 200 LIMIT 1);
    END IF;
    IF i % 8 = 0 THEN
      DELETE FROM public.conc_nopk
       WHERE ctid = (SELECT ctid FROM public.conc_nopk WHERE a = (i + 3) % 200 LIMIT 1);
    END IF;
    COMMIT;
    PERFORM pg_sleep(0.005);
  END LOOP;
END $d$
$q$);

-- create_sync while both writers are running.
SELECT lake_sync.create_sync('public.conc_pk'::regclass);
SELECT lake_sync.create_sync('public.conc_nopk'::regclass);

-- Informational: 1 means the writer was still running when create_sync returned.
SELECT dblink_is_busy('w_pk') AS pk_writer_busy_after_create,
       dblink_is_busy('w_nopk') AS nopk_writer_busy_after_create;

-- Wait for the writers; dblink_get_result raises if a writer failed.
DO $$
BEGIN
  WHILE dblink_is_busy('w_pk') = 1 OR dblink_is_busy('w_nopk') = 1 LOOP
    PERFORM pg_sleep(0.1);
  END LOOP;
END $$;
SELECT * FROM dblink_get_result('w_pk') AS t(status text);
SELECT * FROM dblink_get_result('w_nopk') AS t(status text);
SELECT dblink_disconnect('w_pk');
SELECT dblink_disconnect('w_nopk');

SELECT lake_sync.force_sync('public.conc_pk'::regclass)   AS force_pk,
       lake_sync.force_sync('public.conc_nopk'::regclass) AS force_nopk;

RESET client_min_messages;

-- Assertions.
DO $$
DECLARE
  t text;
  h bigint; m bigint; d1 bigint; d2 bigint;
BEGIN
  FOREACH t IN ARRAY ARRAY['conc_pk', 'conc_nopk'] LOOP
    EXECUTE format('SELECT count(*) FROM public.%I', t) INTO h;
    EXECUTE format('SELECT count(*) FROM public.%I', t || '_duckdb_sync') INTO m;
    EXECUTE format('SELECT count(*) FROM (SELECT * FROM public.%I EXCEPT ALL SELECT * FROM public.%I) x',
                   t, t || '_duckdb_sync') INTO d1;
    EXECUTE format('SELECT count(*) FROM (SELECT * FROM public.%I EXCEPT ALL SELECT * FROM public.%I) x',
                   t || '_duckdb_sync', t) INTO d2;
    RAISE NOTICE '%: heap % rows, mirror % rows, heap-only %, mirror-only %', t, h, m, d1, d2;
    IF d1 <> 0 OR d2 <> 0 OR h <> m THEN
      RAISE EXCEPTION '%: heap and mirror differ (heap-only %, mirror-only %)', t, d1, d2;
    END IF;
  END LOOP;

  IF (SELECT count(*) FROM public.conc_pk WHERE note IN ('w', 'u')) = 0 THEN
    RAISE EXCEPTION 'writer on conc_pk made no changes';
  END IF;
  IF (SELECT count(*) FROM public.conc_nopk WHERE b IS DISTINCT FROM 'seed') <= 143 THEN
    RAISE EXCEPTION 'writer on conc_nopk made no changes';
  END IF;

  IF (SELECT count(*) FROM lake_sync.sync_tables
       WHERE heap_table_oid IN ('public.conc_pk'::regclass::oid, 'public.conc_nopk'::regclass::oid)
         AND sync_state = 'ACTIVE') <> 2 THEN
    RAISE EXCEPTION 'expected both tables ACTIVE';
  END IF;
END $$;

-- Cleanup.
SET client_min_messages = warning;
SELECT lake_sync.drop_sync('public.conc_pk'::regclass);
SELECT lake_sync.drop_sync('public.conc_nopk'::regclass);
DROP TABLE public.conc_pk, public.conc_nopk;
RESET client_min_messages;
\echo 'runtime_verify_concurrent_create_sync: PASS'
