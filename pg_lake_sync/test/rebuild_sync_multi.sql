-- rebuild_sync_tables 一次重建多张表的回归测试，在 pglake_test 里运行：
--   psql -h /tmp -X -d pglake_test -v ON_ERROR_STOP=1 -f test/rebuild_sync_multi.sql
-- 覆盖 task.c 中 read_task_result 只用 SELECT 读结果、由 worker 自己清理旧结果的修复：
--   旧版本用 DELETE ... RETURNING 读结果，调用方事务因此拿到 xid，
--   rebuild_sync_tables 在同一个事务里处理第二张表时，run_task 报
--   "lake_sync task cannot run in a transaction that has already written"，
--   该表的 status 变成 error。至少要有两张同步表才会触发。
-- 注意：rebuild_sync_tables('duckdb') 会重建库里所有 duckdb 镜像表，本测试只断言自己建的两张。
-- 每条语句单独提交（lake_sync 的 task 不能在已经写过的事务里调用）
\pset pager off
\set VERBOSITY default

DO $$ BEGIN
  IF to_regclass('public.rb_t1') IS NOT NULL THEN PERFORM lake_sync.drop_sync('public.rb_t1'::regclass); END IF;
  IF to_regclass('public.rb_t2') IS NOT NULL THEN PERFORM lake_sync.drop_sync('public.rb_t2'::regclass); END IF;
EXCEPTION WHEN others THEN NULL;
END $$;
DROP TABLE IF EXISTS public.rb_t1 CASCADE;
DROP TABLE IF EXISTS public.rb_t2 CASCADE;

\echo '== 1. 建两张同步表并等待镜像就绪 =='
CREATE TABLE public.rb_t1 (id int PRIMARY KEY, v text) USING sync;
CREATE TABLE public.rb_t2 (id int PRIMARY KEY, v text) USING sync;
INSERT INTO public.rb_t1 VALUES (1,'a'),(2,'b'),(3,'c');
INSERT INTO public.rb_t2 SELECT g, 'x' FROM generate_series(1, 5) g;
DO $$ BEGIN
  FOR i IN 1..60 LOOP
    EXIT WHEN (SELECT count(*) FROM lake_sync.sync_tables s JOIN pg_class c ON c.oid = s.mirror_table_oid
               WHERE s.heap_table_oid IN ('public.rb_t1'::regclass, 'public.rb_t2'::regclass)) = 2;
    PERFORM pg_sleep(1);
  END LOOP;
END $$;
SELECT lake_sync.force_sync('public.rb_t1'::regclass);
SELECT lake_sync.force_sync('public.rb_t2'::regclass);

\echo '== 2. 一条 SELECT 重建所有 duckdb 镜像表 =='
SELECT heap_table, mirror_type, rows_imported, status FROM lake_sync.rebuild_sync_tables('duckdb') ORDER BY heap_table;
-- 1.14 起 rebuild_sync_tables 是异步的：立即返回 'ok: invalidated, ...'，由 worker 重建
SELECT count(*) FILTER (WHERE status LIKE 'ok: invalidated%') AS n_ok, count(*) AS n_all
  FROM lake_sync.rebuild_sync_tables('duckdb') WHERE heap_table IN ('rb_t1', 'rb_t2') \gset
\echo rebuilt = :n_ok / :n_all
SELECT format($q$DO $d$ BEGIN
  ASSERT %s = 2, '两张表都应该已失效并排队重建，实际 %s/%s';
END $d$;$q$, :n_ok, :n_ok, :n_all) AS assert_sql \gset
:assert_sql

\echo '== 3. 重建后镜像应追平 heap =='
DO $$ DECLARE t text; m text; n bigint; h bigint; BEGIN
  FOREACH t IN ARRAY ARRAY['public.rb_t1', 'public.rb_t2'] LOOP
    n := -1;
    FOR i IN 1..60 LOOP
      -- 等 worker 做完排队的重建：ACTIVE 且队列里已没有这张表
      SELECT mirror_table_oid::regclass::text INTO m FROM lake_sync.sync_tables
       WHERE heap_table_oid = t::regclass AND sync_state = 'ACTIVE'
         AND NOT EXISTS (SELECT 1 FROM lake_sync.pending_resets p WHERE p.heap_table_oid = t::regclass);
      IF m IS NOT NULL THEN
        EXECUTE format('SELECT count(*) FROM %s', m) INTO n;
        EXECUTE format('SELECT count(*) FROM %s', t) INTO h;
        EXIT WHEN n = h;
      END IF;
      PERFORM pg_sleep(1);
    END LOOP;
    ASSERT n = h, format('%s 重建后镜像应与 heap 一致，heap=%s mirror=%s', t, h, n);
  END LOOP;
  RAISE NOTICE 'rebuild_sync_multi: PASS';
END $$;

\echo '== 4. 清理 =='
SELECT lake_sync.drop_sync('public.rb_t1'::regclass);
SELECT lake_sync.drop_sync('public.rb_t2'::regclass);
DROP TABLE IF EXISTS public.rb_t1 CASCADE;
DROP TABLE IF EXISTS public.rb_t2 CASCADE;
SELECT count(*) AS leftover FROM lake_sync.sync_tables WHERE heap_table_oid::regclass::text LIKE '%rb_t_%';
