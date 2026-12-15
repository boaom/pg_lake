-- ADD COLUMN ... DEFAULT 时镜像表回填测试，在 pglake_test 里运行：
--   psql -h /tmp -X -d pglake_test -v ON_ERROR_STOP=1 -f test/ddl_add_column_default.sql
-- 覆盖 ddl_hook.c 中默认值查询必须用新快照（SPI read_only = false）的修复：
--   常量默认值 / stable 默认值：已有镜像行应被回填
--   volatile 默认值：应给出 WARNING，已有镜像行保持 NULL
-- 每条语句单独提交（lake_sync 的 task 不能在已经写过的事务里调用）
\pset pager off
\set VERBOSITY default

DO $$ BEGIN
  IF to_regclass('public.ddl_def_t') IS NOT NULL THEN
    PERFORM lake_sync.drop_sync('public.ddl_def_t'::regclass);
  END IF;
EXCEPTION WHEN others THEN NULL;
END $$;
DROP TABLE IF EXISTS public.ddl_def_t CASCADE;

\echo '== 1. 建同步表并等待镜像就绪 =='
CREATE TABLE public.ddl_def_t (id int PRIMARY KEY, v text) USING sync;
INSERT INTO public.ddl_def_t VALUES (1,'a'),(2,'b'),(3,'c');
DO $$ BEGIN
  FOR i IN 1..60 LOOP
    EXIT WHEN EXISTS (SELECT 1 FROM lake_sync.sync_tables s JOIN pg_class c ON c.oid = s.mirror_table_oid
                      WHERE s.heap_table_oid = 'public.ddl_def_t'::regclass);
    PERFORM pg_sleep(1);
  END LOOP;
END $$;
SELECT mirror_table_oid::regclass AS m FROM lake_sync.sync_tables WHERE heap_table_oid = 'public.ddl_def_t'::regclass \gset
\echo mirror = :m
SELECT lake_sync.force_sync('public.ddl_def_t'::regclass);
SELECT format($q$DO $d$ BEGIN
  FOR i IN 1..60 LOOP
    EXIT WHEN (SELECT count(*) FROM %s) >= 3;
    PERFORM pg_sleep(1);
  END LOOP;
END $d$;$q$, :'m') AS wait_sql \gset
:wait_sql
SELECT count(*) AS mirror_rows_before FROM :m;

\echo '== 2. 三种默认值的 ADD COLUMN =='
ALTER TABLE public.ddl_def_t ADD COLUMN c int DEFAULT 42;                       -- 常量
ALTER TABLE public.ddl_def_t ADD COLUMN t timestamptz DEFAULT now();            -- stable
ALTER TABLE public.ddl_def_t ADD COLUMN r timestamptz DEFAULT clock_timestamp(); -- volatile，期望 WARNING
SELECT pg_sleep(5);

\echo '== 3. 对比 heap 与镜像 =='
SELECT id, v, c, t IS NOT NULL AS t_set, r IS NOT NULL AS r_set FROM public.ddl_def_t ORDER BY id;
SELECT id, v, c, t IS NOT NULL AS t_set, r IS NOT NULL AS r_set FROM :m ORDER BY id;

\echo '== 4. 断言 =='
SELECT format($q$
DO $d$ DECLARE n_c int; n_t int; n_r int; n int; BEGIN
  SELECT count(*), count(*) FILTER (WHERE c = 42), count(*) FILTER (WHERE t IS NOT NULL), count(*) FILTER (WHERE r IS NULL)
    INTO n, n_c, n_t, n_r FROM %s WHERE id IN (1,2,3);
  ASSERT n = 3,   format('镜像应有 3 行已有数据，实际 %%s', n);
  ASSERT n_c = 3, format('常量默认值 c 应回填 3 行，实际 %%s', n_c);
  ASSERT n_t = 3, format('stable 默认值 t 应回填 3 行，实际 %%s', n_t);
  ASSERT n_r = 3, format('volatile 默认值 r 应保持 NULL 3 行，实际 %%s', n_r);
  RAISE NOTICE 'ddl_add_column_default: PASS';
END $d$;
$q$, :'m') AS assert_sql \gset
:assert_sql

\echo '== 5. 清理 =='
SELECT lake_sync.drop_sync('public.ddl_def_t'::regclass);
DROP TABLE IF EXISTS public.ddl_def_t CASCADE;
SELECT count(*) AS leftover FROM lake_sync.sync_tables WHERE heap_table_oid::regclass::text LIKE '%ddl_def_t%';
