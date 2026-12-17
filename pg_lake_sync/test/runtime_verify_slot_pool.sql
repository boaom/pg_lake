-- Runtime verification of the shared replication slot pool (1.15).
-- Run against a database with pg_lake_sync 1.15 and a running sync worker:
--   psql -X -d <db> -f test/runtime_verify_slot_pool.sql
-- Every "diff" column must be 0 and every "ok" column true.
\set ON_ERROR_STOP 1
\pset pager off

-- rows that differ between a heap table and its mirror (both directions)
CREATE FUNCTION pg_temp.diff(t regclass) RETURNS bigint LANGUAGE plpgsql AS $$
DECLARE n bigint; m text := t::text || '_duckdb_sync';
BEGIN
  EXECUTE format('SELECT (SELECT count(*) FROM (SELECT * FROM %s EXCEPT ALL SELECT * FROM %s) a)'
                 ' + (SELECT count(*) FROM (SELECT * FROM %s EXCEPT ALL SELECT * FROM %s) b)', t, m, m, t)
    INTO n;
  RETURN n;
END $$;

-- wait until every listed table matches its mirror
CREATE FUNCTION pg_temp.wait_match(ts regclass[], secs int DEFAULT 40) RETURNS text LANGUAGE plpgsql AS $$
DECLARE s bigint; t regclass;
BEGIN
  FOR i IN 1 .. secs * 2 LOOP
    s := 0;
    FOREACH t IN ARRAY ts LOOP s := s + pg_temp.diff(t); END LOOP;
    IF s = 0 THEN RETURN 'ok'; END IF;
    PERFORM pg_sleep(0.5);
  END LOOP;
  RETURN 'MISMATCH ' || s;
END $$;

SELECT format('DROP TABLE IF EXISTS pp_%s CASCADE', g) FROM generate_series(1, 22) g \gexec
DROP TABLE IF EXISTS pp_part CASCADE;

\echo '=== 1. 22 tables share one slot and one publication'
SELECT format('CREATE TABLE pp_%s (id int PRIMARY KEY, v text)', g) FROM generate_series(1, 22) g \gexec
SELECT format('INSERT INTO pp_%s SELECT i, ''init'' || i FROM generate_series(1, %s) i', g, 10 * g)
  FROM generate_series(1, 22) g \gexec
SELECT format('SELECT lake_sync.create_sync(%L::regclass)', 'pp_' || g) FROM generate_series(1, 22) g \gexec

SELECT count(*) AS members, count(DISTINCT replication_slot_name) AS slots,
       count(DISTINCT publication_name) AS pubs,
       bool_and(replication_slot_name = (SELECT slot_name FROM lake_sync.pool_names())) AS ok_pool_slot
  FROM lake_sync.sync_tables WHERE heap_table_oid::regclass::text LIKE 'pp\_%';
SELECT count(*) AS slots_in_db FROM pg_replication_slots WHERE database = current_database();

SELECT format('INSERT INTO pp_%s SELECT i, ''inc'' || i FROM generate_series(1000, 1020) i', g)
  FROM generate_series(1, 22) g \gexec
SELECT format('UPDATE pp_%s SET v = ''upd'' WHERE id <= 3', g) FROM generate_series(1, 22) g \gexec
SELECT format('DELETE FROM pp_%s WHERE id = 5', g) FROM generate_series(1, 22) g \gexec
SELECT pg_temp.wait_match(array(SELECT ('pp_' || g)::regclass FROM generate_series(1, 22) g)) AS all_22;

\echo '=== 2. a paused table is spooled, the others keep applying, resume replays the spool'
SELECT lake_sync.pause_sync('pp_2'::regclass);
INSERT INTO pp_2 SELECT i, 'paused' || i FROM generate_series(2000, 2049) i;
UPDATE pp_2 SET v = 'paused-upd' WHERE id = 1;
INSERT INTO pp_1 VALUES (2000, 'after pause');
SELECT pg_temp.wait_match(ARRAY['pp_1'::regclass]) AS pp_1_live;
SELECT pg_temp.diff('pp_2') > 0 AS ok_pp_2_stale,
       (SELECT count(*) FROM lake_sync.change_spool WHERE heap_table_oid = 'pp_2'::regclass) > 0 AS ok_spooled,
       (SELECT spool_lsn IS NOT NULL FROM lake_sync.sync_tables WHERE heap_table_oid = 'pp_2'::regclass) AS ok_spool_lsn,
       (SELECT s.confirmed_flush_lsn >= t.spool_lsn FROM pg_replication_slots s, lake_sync.sync_tables t
         WHERE s.slot_name = t.replication_slot_name AND t.heap_table_oid = 'pp_2'::regclass) AS ok_slot_moved_on;
SELECT lake_sync.resume_sync('pp_2'::regclass);
SELECT pg_temp.wait_match(ARRAY['pp_2'::regclass]) AS pp_2_after_resume;
SELECT count(*) AS spool_rows_left FROM lake_sync.change_spool WHERE heap_table_oid = 'pp_2'::regclass;

\echo '=== 3. force_sync of one member; changes of another member read by it are spooled and applied later'
INSERT INTO pp_8 SELECT i, 'before force' || i FROM generate_series(3000, 3010) i;
INSERT INTO pp_3 SELECT i, 'force' || i FROM generate_series(3000, 3099) i;
SELECT lake_sync.force_sync('pp_3'::regclass) AS forced;
SELECT pg_temp.diff('pp_3') AS pp_3_diff_right_after_force;
SELECT pg_temp.wait_match(ARRAY['pp_8'::regclass]) AS pp_8_later;

\echo '=== 4. reset_sync of a member (notice text of the spec)'
UPDATE pp_4 SET v = 'before reset';
SELECT lake_sync.reset_sync('pp_4'::regclass);
SELECT pg_temp.diff('pp_4') AS pp_4_diff_after_reset;
INSERT INTO pp_4 VALUES (4000, 'after reset');
SELECT pg_temp.wait_match(ARRAY['pp_4'::regclass]) AS pp_4_incremental;

\echo '=== 5. a member in ERROR keeps its changes; reset_sync recovers it'
UPDATE lake_sync.sync_tables SET sync_state = 'ERROR', error_message = 'simulated failure'
 WHERE heap_table_oid = 'pp_9'::regclass;
INSERT INTO pp_9 SELECT i, 'err' || i FROM generate_series(5000, 5009) i;
INSERT INTO pp_10 VALUES (5000, 'neighbour');
SELECT pg_temp.wait_match(ARRAY['pp_10'::regclass]) AS neighbour_live;
SELECT pg_temp.diff('pp_9') > 0 AS ok_pp_9_stale,
       (SELECT count(*) FROM lake_sync.change_spool WHERE heap_table_oid = 'pp_9'::regclass) > 0 AS ok_spooled;
SELECT lake_sync.reset_sync('pp_9'::regclass);
SELECT sync_state, error_message FROM lake_sync.sync_tables WHERE heap_table_oid = 'pp_9'::regclass;
SELECT pg_temp.diff('pp_9') AS pp_9_diff,
       (SELECT count(*) FROM lake_sync.change_spool WHERE heap_table_oid = 'pp_9'::regclass) AS spool_rows_left;
INSERT INTO pp_9 VALUES (5100, 'after recover');
SELECT pg_temp.wait_match(ARRAY['pp_9'::regclass]) AS pp_9_incremental;

\echo '=== 6. drop_sync and DROP TABLE leave the shared slot to the others'
SELECT lake_sync.drop_sync('pp_6'::regclass);
DROP TABLE pp_7;
SELECT NOT EXISTS (SELECT 1 FROM pg_publication_tables WHERE pubname LIKE 'sync_pool_pub_%'
                    AND tablename IN ('pp_6', 'pp_7')) AS ok_out_of_pub,
       NOT EXISTS (SELECT 1 FROM lake_sync.sync_tables
                    WHERE heap_table_oid::regclass::text IN ('pp_6', 'pp_7')) AS ok_out_of_sync_tables,
       to_regclass('pp_6_duckdb_sync') IS NULL AND to_regclass('pp_7_duckdb_sync') IS NULL AS ok_mirrors_gone,
       (SELECT count(*) FROM pg_replication_slots WHERE database = current_database()) AS slots_in_db;
INSERT INTO pp_6 VALUES (6000, 'not synced any more');
INSERT INTO pp_11 VALUES (6000, 'still synced');
SELECT pg_temp.wait_match(ARRAY['pp_11'::regclass]) AS pp_11_live;

\echo '=== 7. a partitioned table in the pool'
CREATE TABLE pp_part (id int, k int, v text, PRIMARY KEY (id, k)) PARTITION BY RANGE (k);
CREATE TABLE pp_part_1 PARTITION OF pp_part FOR VALUES FROM (0) TO (100);
CREATE TABLE pp_part_2 PARTITION OF pp_part FOR VALUES FROM (100) TO (200);
INSERT INTO pp_part SELECT g, g % 200, 'p' || g FROM generate_series(1, 400) g;
SELECT lake_sync.create_sync('pp_part'::regclass);
INSERT INTO pp_part SELECT g, g % 200, 'p' || g FROM generate_series(401, 500) g;
UPDATE pp_part SET v = 'moved', k = 150 WHERE id = 10;
DELETE FROM pp_part WHERE id BETWEEN 20 AND 29;
SELECT pg_temp.wait_match(ARRAY['pp_part'::regclass]) AS pp_part_live;

\echo '=== 8. final state'
SELECT pg_temp.wait_match(array(SELECT heap_table_oid::regclass FROM lake_sync.sync_tables
                                 WHERE heap_table_oid::regclass::text LIKE 'pp\_%')) AS all_members;
SELECT sync_state, count(*) FROM lake_sync.sync_tables GROUP BY 1 ORDER BY 1;
SELECT count(*) AS spool_rows FROM lake_sync.change_spool;
SELECT s.slot_name, s.confirmed_flush_lsn, p.consumed_lsn, s.confirmed_flush_lsn = p.consumed_lsn AS ok_advanced
  FROM pg_replication_slots s JOIN lake_sync.slot_pool p USING (slot_name);
SELECT table_name, replication_slot_name, publication_name FROM pg_catalog.sync_status
 WHERE table_name IN ('pp_1', 'pp_part') ORDER BY 1;

\echo '=== 9. writes to unsynced tables only: the shared slot still moves on'
CREATE FUNCTION pg_temp.wait_slot(target pg_lsn, secs int DEFAULT 40) RETURNS boolean LANGUAGE plpgsql AS $$
BEGIN
  FOR i IN 1 .. secs * 2 LOOP
    IF (SELECT min(s.confirmed_flush_lsn) FROM pg_replication_slots s
          JOIN lake_sync.slot_pool p USING (slot_name)) >= target THEN
      RETURN true;
    END IF;
    PERFORM pg_sleep(0.5);
  END LOOP;
  RETURN false;
END $$;
DROP TABLE IF EXISTS pp_noise;
CREATE TABLE pp_noise (id int, pad text);
INSERT INTO pp_noise SELECT g, repeat('x', 200) FROM generate_series(1, 50000) g;
SELECT pg_current_wal_flush_lsn() AS noise_end \gset
SELECT pg_temp.wait_slot(:'noise_end') AS ok_slot_past_unsynced_writes;
SELECT pg_temp.wait_match(array(SELECT heap_table_oid::regclass FROM lake_sync.sync_tables
                                 WHERE heap_table_oid::regclass::text LIKE 'pp\_%')) AS all_members_after_noise;
DROP TABLE pp_noise;
