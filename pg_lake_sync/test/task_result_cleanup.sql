-- task 结果读取/清理的回归测试，在 pglake_test 里运行：
--   psql -h /tmp -X -d pglake_test -v ON_ERROR_STOP=1 -f test/task_result_cleanup.sql
-- 覆盖 task.c 中 read_task_result 只读、由 worker 自己清理 lake_sync.task_results 的行为：
--   1. 同一事务里连续跑多个任务：调用方不能因为读结果而拿到 xid
--   2. 过期（超过 5 分钟）没人取的结果行，会被下一个任务的 worker 清掉
--   3. 任务失败时，错误信息要原样传回调用方（不是 "finished without a result"）
-- 每条语句单独提交（lake_sync 的 task 不能在已经写过的事务里调用）
\pset pager off
\set VERBOSITY default

DO $$ BEGIN
  IF to_regclass('public.tr_t') IS NOT NULL THEN
    PERFORM lake_sync.drop_sync('public.tr_t'::regclass);
  END IF;
EXCEPTION WHEN others THEN NULL;
END $$;
DROP TABLE IF EXISTS public.tr_t CASCADE;
DROP TABLE IF EXISTS public.tr_plain CASCADE;
DELETE FROM lake_sync.task_results WHERE task_id = -1;

\echo '== 1. 建同步表并等待镜像就绪 =='
CREATE TABLE public.tr_t (id int PRIMARY KEY, v text) USING sync;
CREATE TABLE public.tr_plain (id int PRIMARY KEY);
INSERT INTO public.tr_t VALUES (1,'a'),(2,'b'),(3,'c');
DO $$ BEGIN
  FOR i IN 1..60 LOOP
    EXIT WHEN EXISTS (SELECT 1 FROM lake_sync.sync_tables s JOIN pg_class c ON c.oid = s.mirror_table_oid
                      WHERE s.heap_table_oid = 'public.tr_t'::regclass);
    PERFORM pg_sleep(1);
  END LOOP;
END $$;
SELECT lake_sync.force_sync('public.tr_t'::regclass);

\echo '== 2. 同一事务连续跑 3 个任务，调用方不应拿到 xid =='
BEGIN;
SELECT lake_sync.force_sync('public.tr_t'::regclass);
SELECT txid_current_if_assigned() IS NULL AS no_xid_1 \gset
SELECT lake_sync.force_sync('public.tr_t'::regclass);
SELECT txid_current_if_assigned() IS NULL AS no_xid_2 \gset
SELECT lake_sync.force_sync('public.tr_t'::regclass);
SELECT txid_current_if_assigned() IS NULL AS no_xid_3 \gset
COMMIT;
SELECT format($q$DO $d$ BEGIN
  ASSERT %L::boolean AND %L::boolean AND %L::boolean,
         '连续任务后调用方事务不应有 xid: %s %s %s';
END $d$;$q$, :'no_xid_1', :'no_xid_2', :'no_xid_3', :'no_xid_1', :'no_xid_2', :'no_xid_3') AS assert_sql \gset
:assert_sql

\echo '== 3. 过期结果行由 worker 清理 =='
INSERT INTO lake_sync.task_results (task_id, ok, message, finished_at)
  VALUES (-1, true, 'stale', now() - interval '10 minutes');
SELECT count(*) AS stale_before FROM lake_sync.task_results WHERE task_id = -1 \gset
SELECT lake_sync.force_sync('public.tr_t'::regclass);
SELECT count(*) AS stale_after FROM lake_sync.task_results WHERE task_id = -1 \gset
\echo stale rows: :stale_before -> :stale_after
SELECT format($q$DO $d$ BEGIN
  ASSERT %s = 1, '测试前提：应已插入 1 条过期行，实际 %s';
  ASSERT %s = 0, '过期结果行应被 worker 清掉，实际还剩 %s';
END $d$;$q$, :stale_before, :stale_before, :stale_after, :stale_after) AS assert_sql \gset
:assert_sql

\echo '== 4. 任务失败：错误信息要传回调用方 =='
DO $$ BEGIN
  BEGIN
    PERFORM lake_sync.force_sync('public.tr_plain'::regclass);
  EXCEPTION WHEN others THEN
    ASSERT SQLERRM NOT LIKE '%finished without a result%', '不应是 worker 没写结果: ' || SQLERRM;
    ASSERT SQLERRM NOT LIKE '%already written%', '不应是 already written: ' || SQLERRM;
    RAISE NOTICE 'task error propagated: %', SQLERRM;
    RETURN;
  END;
  RAISE EXCEPTION '对未同步的表 force_sync 应该报错';
END $$;
-- 失败之后同一个会话里还能继续跑任务
SELECT lake_sync.force_sync('public.tr_t'::regclass);
DO $$ BEGIN RAISE NOTICE 'task_result_cleanup: PASS'; END $$;

\echo '== 5. 清理 =='
SELECT lake_sync.drop_sync('public.tr_t'::regclass);
DROP TABLE IF EXISTS public.tr_t CASCADE;
DROP TABLE IF EXISTS public.tr_plain CASCADE;
SELECT count(*) AS leftover FROM lake_sync.sync_tables WHERE heap_table_oid::regclass::text LIKE '%tr_t%';
