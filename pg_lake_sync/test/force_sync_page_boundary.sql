-- WAL 插入位置正好落在新页页头之后时，apply_changes_ex 的预刷盘不能报错，在 pglake_test 里运行：
--   psql -h /tmp -X -d pglake_test -v ON_ERROR_STOP=1 -f test/force_sync_page_boundary.sql
-- 覆盖 pg_lake_sync.c 中 apply_changes_ex 在 peek 之前的 WAL 刷盘：
--   上一条记录刚好结束在 WAL 页尾时，GetXLogInsertRecPtr() 返回的是下一页页头之后的位置
--   (LSN % 8192 = 24，段首页是 40)，XLogFlush 只能刷到页起点，于是报
--   "xlog flush request ... is not satisfied --- flushed only to ..."。
-- 做法：用 pg_logical_emit_message 把插入位置精确垫到页尾，再直接调用 apply_changes_ex。
-- 垫不到位置时测试会失败（不会空跑通过）。
\pset pager off
\set VERBOSITY default

DO $$ BEGIN
  IF to_regclass('public.pb_t') IS NOT NULL THEN
    PERFORM lake_sync.drop_sync('public.pb_t'::regclass);
  END IF;
EXCEPTION WHEN others THEN NULL;
END $$;
DROP TABLE IF EXISTS public.pb_t CASCADE;

\echo '== 1. 建同步表并等待镜像就绪 =='
CREATE TABLE public.pb_t (id int PRIMARY KEY, v text) USING sync;
INSERT INTO public.pb_t VALUES (1,'a'),(2,'b'),(3,'c');
DO $$ BEGIN
  FOR i IN 1..60 LOOP
    EXIT WHEN EXISTS (SELECT 1 FROM lake_sync.sync_tables s JOIN pg_class c ON c.oid = s.mirror_table_oid
                      WHERE s.heap_table_oid = 'public.pb_t'::regclass);
    PERFORM pg_sleep(1);
  END LOOP;
END $$;
SELECT lake_sync.force_sync('public.pb_t'::regclass);

\echo '== 2. 把 WAL 插入位置垫到页头之后，直接调用 apply_changes_ex =='
DO $$
DECLARE
  l pg_lsn; l2 pg_lsn; ov int := NULL; ov2 int; off int; rem int;
  hit boolean := false; tries int := 0;
BEGIN
  -- 量一条空消息的 WAL 记录大小（两次一致才算数，避免跨页干扰）
  FOR i IN 1..30 LOOP
    l := pg_current_wal_insert_lsn();
    PERFORM pg_logical_emit_message(false, 'pad', '');
    l2 := pg_current_wal_insert_lsn();
    ov2 := (l2 - l)::int;
    IF ov2 = ov THEN EXIT; END IF;
    ov := ov2;
  END LOOP;
  ASSERT ov2 = ov AND ov > 0 AND ov < 512, format('无法量出空消息的记录大小: %s / %s', ov, ov2);

  FOR i IN 1..200 LOOP
    tries := i;
    l := pg_current_wal_insert_lsn();
    off := ((l - '0/0'::pg_lsn) % 8192)::int;
    IF off IN (24, 40) THEN hit := true; EXIT; END IF;
    rem := 8192 - off;
    IF rem >= ov THEN
      -- 刚好填满本页；数据 >= 256 字节时记录头多 3 字节，要从填充里扣掉，否则会多出 8 字节溢到下一页
      PERFORM pg_logical_emit_message(false, 'pad', repeat('x', rem - ov - CASE WHEN rem - ov >= 256 THEN 3 ELSE 0 END));
    ELSE
      PERFORM pg_logical_emit_message(false, 'pad', repeat('x', rem));       -- 跨到下一页再试
    END IF;
  END LOOP;
  ASSERT hit, format('没能把 WAL 插入位置垫到页头之后（试了 %s 次，最后 off=%s）', tries, off);
  RAISE NOTICE 'aligned: insert lsn = % (page offset %), tries = %', l, off, tries;

  -- 立刻调用：此时 GetXLogInsertRecPtr() 正好在页头之后
  BEGIN
    PERFORM * FROM lake_sync.apply_changes_ex('public.pb_t'::regclass);
  EXCEPTION WHEN others THEN
    RAISE EXCEPTION 'apply_changes_ex 在页头边界处报错: %', SQLERRM;
  END;
  RAISE NOTICE 'force_sync_page_boundary: PASS';
END $$;

\echo '== 3. 清理 =='
SELECT lake_sync.drop_sync('public.pb_t'::regclass);
DROP TABLE IF EXISTS public.pb_t CASCADE;
SELECT count(*) AS leftover FROM lake_sync.sync_tables WHERE heap_table_oid::regclass::text LIKE '%pb_t%';
