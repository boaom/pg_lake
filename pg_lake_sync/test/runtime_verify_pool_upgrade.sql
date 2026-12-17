-- Runtime verification of the 1.14 -> 1.15 upgrade with a legacy (per-table slot) sync table.
-- Run against a database at 1.14 that has an ACTIVE table synced through its own slot:
--   psql -X -v legacy=sync_pk -d <db> -f test/runtime_verify_pool_upgrade.sql
-- Every "diff" column must be 0 and every "ok" column true.
\set ON_ERROR_STOP 1
\pset pager off
\if :{?legacy}
\else
\set legacy sync_pk
\endif

CREATE FUNCTION pg_temp.diff(t regclass) RETURNS bigint LANGUAGE plpgsql AS $$
DECLARE n bigint; m text := t::text || '_duckdb_sync';
BEGIN
  EXECUTE format('SELECT (SELECT count(*) FROM (SELECT * FROM %s EXCEPT ALL SELECT * FROM %s) a)'
                 ' + (SELECT count(*) FROM (SELECT * FROM %s EXCEPT ALL SELECT * FROM %s) b)', t, m, m, t)
    INTO n;
  RETURN n;
END $$;

CREATE FUNCTION pg_temp.wait_match(t regclass, secs int DEFAULT 40) RETURNS text LANGUAGE plpgsql AS $$
DECLARE s bigint;
BEGIN
  FOR i IN 1 .. secs * 2 LOOP
    s := pg_temp.diff(t);
    IF s = 0 THEN RETURN 'ok'; END IF;
    PERFORM pg_sleep(0.5);
  END LOOP;
  RETURN 'MISMATCH ' || s;
END $$;

\echo '=== 0. before the upgrade'
SELECT extversion FROM pg_extension WHERE extname = 'pg_lake_sync';
SELECT heap_table_oid::regclass AS heap, sync_state, replication_slot_name, publication_name
  FROM lake_sync.sync_tables WHERE heap_table_oid = :'legacy'::regclass;
SELECT replication_slot_name AS old_slot, publication_name AS old_pub
  FROM lake_sync.sync_tables WHERE heap_table_oid = :'legacy'::regclass \gset

\echo '=== 1. upgrade to 1.15'
ALTER EXTENSION pg_lake_sync UPDATE TO '1.15';
SELECT extversion FROM pg_extension WHERE extname = 'pg_lake_sync';

\echo '=== 2. the legacy table keeps syncing through its own slot'
SELECT format('INSERT INTO %s SELECT * FROM %s LIMIT 0', :'legacy', :'legacy') \gexec
SELECT format('UPDATE %s SET %I = %I WHERE ctid IN (SELECT ctid FROM %s LIMIT 5)',
              :'legacy', a.attname, a.attname, :'legacy')
  FROM pg_attribute a
 WHERE a.attrelid = :'legacy'::regclass AND a.attnum > 0 AND NOT a.attisdropped
   AND a.attnum NOT IN (SELECT unnest(indkey) FROM pg_index WHERE indrelid = :'legacy'::regclass AND indisprimary)
 ORDER BY a.attnum LIMIT 1 \gexec
SELECT pg_temp.wait_match(:'legacy'::regclass) AS legacy_live;
SELECT replication_slot_name = :'old_slot' AS ok_still_legacy FROM lake_sync.sync_tables
 WHERE heap_table_oid = :'legacy'::regclass;

\echo '=== 3. reset_sync moves it to the shared slot'
SELECT lake_sync.reset_sync(:'legacy'::regclass);
SELECT sync_state, replication_slot_name, publication_name,
       replication_slot_name = (SELECT slot_name FROM lake_sync.pool_names()) AS ok_pool_slot
  FROM lake_sync.sync_tables WHERE heap_table_oid = :'legacy'::regclass;
SELECT NOT EXISTS (SELECT 1 FROM pg_replication_slots WHERE slot_name = :'old_slot') AS ok_old_slot_gone,
       NOT EXISTS (SELECT 1 FROM pg_publication WHERE pubname = :'old_pub') AS ok_old_pub_gone,
       pg_temp.diff(:'legacy'::regclass) AS diff_after_reset;

\echo '=== 4. incremental changes after the move'
SELECT format('DELETE FROM %s WHERE ctid IN (SELECT ctid FROM %s LIMIT 3)', :'legacy', :'legacy') \gexec
SELECT pg_temp.wait_match(:'legacy'::regclass) AS pooled_live;
SELECT s.slot_name, s.confirmed_flush_lsn, p.consumed_lsn
  FROM pg_replication_slots s JOIN lake_sync.slot_pool p USING (slot_name);
SELECT table_name, sync_state, replication_slot_name, publication_name FROM pg_catalog.sync_status ORDER BY 1;
