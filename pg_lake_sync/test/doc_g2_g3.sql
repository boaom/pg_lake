-- G2 / G3 回归测试（pg_lake_sync 1.12），在 pglake_test 里运行：
--   psql -h /tmp -X -d pglake_test -v ON_ERROR_STOP=1 -f test/doc_g2_g3.sql
-- G3: lake_sync.force_sync 返回 boolean true
-- G2: pg_catalog.sync_status 可查询，列和 lake_sync.sync_status 完全一致，PUBLIC 可读
\set ON_ERROR_STOP on

DROP TABLE IF EXISTS g23_t;
CREATE TABLE g23_t (id int PRIMARY KEY, v text);
SELECT lake_sync.create_sync('g23_t'::regclass);
INSERT INTO g23_t SELECT g, 'v' || g FROM generate_series(1, 500) g;

\echo '== G3: force_sync 的返回值（文档期望 t）=='
SELECT lake_sync.force_sync('g23_t'::regclass);
SELECT lake_sync.force_sync('g23_t'::regclass::oid);

DO $$
DECLARE r boolean; n_heap bigint; n_mirror bigint;
BEGIN
  r := lake_sync.force_sync('g23_t'::regclass);
  ASSERT r IS TRUE, format('force_sync 应返回 true，实际 %s', r);
  ASSERT pg_typeof(lake_sync.force_sync('g23_t'::regclass)) = 'boolean'::regtype, 'force_sync 返回类型应为 boolean';
  SELECT count(*) INTO n_heap FROM g23_t;
  SELECT count(*) INTO n_mirror FROM g23_t_duckdb_sync;
  ASSERT n_heap = n_mirror, format('force_sync 后行数应一致 heap=%s mirror=%s', n_heap, n_mirror);
END $$;

\echo '== G2: pg_catalog.sync_status =='
SELECT table_name, sync_state FROM pg_catalog.sync_status WHERE table_name = 'g23_t';
SELECT * FROM pg_catalog.sync_status WHERE sync_lag_seconds > 60 ORDER BY sync_lag_seconds DESC;
SELECT * FROM pg_catalog.sync_status WHERE sync_state <> 'ACTIVE';

DO $$
DECLARE cols_cat text; cols_lake text; n int; v_nsp name; v_ext name;
BEGIN
  SELECT string_agg(attname || ':' || format_type(atttypid, atttypmod), ',' ORDER BY attnum) INTO cols_cat
    FROM pg_attribute WHERE attrelid = 'pg_catalog.sync_status'::regclass AND attnum > 0 AND NOT attisdropped;
  SELECT string_agg(attname || ':' || format_type(atttypid, atttypmod), ',' ORDER BY attnum) INTO cols_lake
    FROM pg_attribute WHERE attrelid = 'lake_sync.sync_status'::regclass AND attnum > 0 AND NOT attisdropped;
  ASSERT cols_cat = cols_lake, format('列应一致: %s vs %s', cols_cat, cols_lake);

  SELECT count(*) INTO n FROM pg_catalog.sync_status WHERE table_name = 'g23_t';
  ASSERT n = 1, format('pg_catalog.sync_status 应有 g23_t 一行，实际 %s', n);

  -- 两个视图行数一致
  ASSERT (SELECT count(*) FROM pg_catalog.sync_status) = (SELECT count(*) FROM lake_sync.sync_status),
         '两个视图的行数应一致';

  -- 视图属于扩展，DROP EXTENSION 时会一起删
  SELECT e.extname INTO v_ext
    FROM pg_depend d JOIN pg_extension e ON e.oid = d.refobjid
   WHERE d.classid = 'pg_class'::regclass AND d.objid = 'pg_catalog.sync_status'::regclass
     AND d.refclassid = 'pg_extension'::regclass AND d.deptype = 'e';
  ASSERT v_ext = 'pg_lake_sync', format('pg_catalog.sync_status 应是 pg_lake_sync 的成员，实际 %s', v_ext);

  -- allow_system_table_mods 不能留在会话里
  ASSERT current_setting('allow_system_table_mods') = 'off', 'allow_system_table_mods 应为 off';

  RAISE NOTICE 'doc_g2_g3: PASS';
END $$;

-- 非超级用户也能读（GRANT SELECT TO PUBLIC）
DO $$
BEGIN
  ASSERT has_table_privilege('public', 'pg_catalog.sync_status', 'SELECT'), 'PUBLIC 应有 SELECT 权限';
END $$;

DROP TABLE g23_t;
