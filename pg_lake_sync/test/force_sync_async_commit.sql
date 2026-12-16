-- synchronous_commit = off 时 force_sync 必须追平镜像的回归测试，在 pglake_test 里运行：
--   psql -h /tmp -X -d pglake_test -v ON_ERROR_STOP=1 -f test/force_sync_async_commit.sql
-- 覆盖 pg_lake_sync.c 中 apply_changes_ex 在 peek 之前先 XLogFlush 的修复：
--   异步提交的 WAL 还在 WAL 缓冲区时，逻辑解码读不到，force_sync 第一轮 peeked = 0 就退出，
--   返回时镜像还是旧数据（要等 walwriter 刷盘后由后台 worker 补上）。
-- 断言都在 force_sync 返回后立刻检查，中间不等待。
-- 每条语句单独提交（lake_sync 的 task 不能在已经写过的事务里调用）
\pset pager off
\set VERBOSITY default

DO $$ BEGIN
  IF to_regclass('public.fs_async_t') IS NOT NULL THEN
    PERFORM lake_sync.drop_sync('public.fs_async_t'::regclass);
  END IF;
EXCEPTION WHEN others THEN NULL;
END $$;
DROP TABLE IF EXISTS public.fs_async_t CASCADE;

\echo '== 1. 建同步表并等待镜像就绪 =='
CREATE TABLE public.fs_async_t (id int PRIMARY KEY, v text) USING sync;
INSERT INTO public.fs_async_t VALUES (1,'a'),(2,'b'),(3,'c');
DO $$ BEGIN
  FOR i IN 1..60 LOOP
    EXIT WHEN EXISTS (SELECT 1 FROM lake_sync.sync_tables s JOIN pg_class c ON c.oid = s.mirror_table_oid
                      WHERE s.heap_table_oid = 'public.fs_async_t'::regclass);
    PERFORM pg_sleep(1);
  END LOOP;
END $$;
SELECT mirror_table_oid::regclass AS m FROM lake_sync.sync_tables WHERE heap_table_oid = 'public.fs_async_t'::regclass \gset
\echo mirror = :m
SELECT lake_sync.force_sync('public.fs_async_t'::regclass);
SELECT format($q$DO $d$ BEGIN
  FOR i IN 1..60 LOOP
    EXIT WHEN (SELECT count(*) FROM %s) >= 3;
    PERFORM pg_sleep(1);
  END LOOP;
END $d$;$q$, :'m') AS wait_sql \gset
:wait_sql

-- 本会话改成异步提交：与服务器配置无关，保证提交后的 WAL 不会立刻被刷盘
SET synchronous_commit = off;
SHOW synchronous_commit;

\echo '== 2. 第 1 轮：插入 1000 行后 force_sync =='
INSERT INTO public.fs_async_t SELECT g, 'x' FROM generate_series(101, 1100) g;
SELECT lake_sync.force_sync('public.fs_async_t'::regclass);
SELECT (SELECT count(*) FROM public.fs_async_t) AS heap_n, (SELECT count(*) FROM :m) AS mirror_n \gset
\echo heap = :heap_n, mirror = :mirror_n
SELECT format($q$DO $d$ BEGIN
  ASSERT %s = %s, 'round 1: force_sync 返回时镜像应与 heap 一致，heap=%s mirror=%s';
END $d$;$q$, :heap_n, :mirror_n, :heap_n, :mirror_n) AS assert_sql \gset
:assert_sql

\echo '== 3. 第 2 轮：更新 100、删除 50、插入 500 后 force_sync =='
UPDATE public.fs_async_t SET v = 'u' WHERE id BETWEEN 101 AND 200;
DELETE FROM public.fs_async_t WHERE id BETWEEN 1001 AND 1050;
INSERT INTO public.fs_async_t SELECT g, 'z' FROM generate_series(2001, 2500) g;
SELECT lake_sync.force_sync('public.fs_async_t'::regclass);
SELECT (SELECT count(*) FROM public.fs_async_t) AS heap_n, (SELECT count(*) FROM :m) AS mirror_n,
       (SELECT count(*) FROM :m WHERE v = 'u') AS mirror_updated \gset
\echo heap = :heap_n, mirror = :mirror_n, mirror_updated = :mirror_updated
SELECT format($q$DO $d$ BEGIN
  ASSERT %s = %s, 'round 2: force_sync 返回时镜像应与 heap 一致，heap=%s mirror=%s';
  ASSERT %s = 100, 'round 2: 镜像里应有 100 行更新后的值，实际 %s';
END $d$;$q$, :heap_n, :mirror_n, :heap_n, :mirror_n, :mirror_updated, :mirror_updated) AS assert_sql \gset
:assert_sql

\echo '== 4. 第 3 轮：没有新变更，force_sync 不应出错也不应改变数据 =='
SELECT lake_sync.force_sync('public.fs_async_t'::regclass);
SELECT (SELECT count(*) FROM public.fs_async_t) AS heap_n, (SELECT count(*) FROM :m) AS mirror_n \gset
SELECT format($q$DO $d$ BEGIN
  ASSERT %s = %s, 'round 3: 无新变更时镜像应保持一致，heap=%s mirror=%s';
  RAISE NOTICE 'force_sync_async_commit: PASS';
END $d$;$q$, :heap_n, :mirror_n, :heap_n, :mirror_n) AS assert_sql \gset
:assert_sql

RESET synchronous_commit;

\echo '== 5. 清理 =='
SELECT lake_sync.drop_sync('public.fs_async_t'::regclass);
DROP TABLE IF EXISTS public.fs_async_t CASCADE;
SELECT count(*) AS leftover FROM lake_sync.sync_tables WHERE heap_table_oid::regclass::text LIKE '%fs_async_t%';
