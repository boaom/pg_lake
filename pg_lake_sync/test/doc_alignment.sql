-- 对照《DuckDB 加速功能.md》的同步表功能测试，在 pglake_test 里运行
-- 每条语句单独提交（lake_sync 的 task 不能在已经写过的事务里调用）
\pset pager off
\set VERBOSITY default
\echo '== 0. apply worker 注册 =='
SELECT c.relname, c.relkind FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace WHERE n.nspname='extension_base' AND c.relkind IN ('r','v') ORDER BY 1;
SELECT p.oid::regprocedure FROM pg_proc p JOIN pg_namespace n ON n.oid=p.pronamespace WHERE n.nspname='extension_base' AND p.proname ILIKE '%worker%';
SELECT pid, backend_type, application_name, state FROM pg_stat_activity WHERE backend_type ILIKE '%extension base%';

DROP TABLE IF EXISTS doc_orders, doc_customers CASCADE;

\echo '== 1. 方式一：CREATE TABLE ... USING sync =='
CREATE TABLE doc_orders (
    o_id bigint PRIMARY KEY, o_customer text,
    o_amount numeric(12,2), o_ts timestamptz DEFAULT now()
) USING sync;
INSERT INTO doc_orders VALUES (1,'c1',10),(2,'c2',20),(3,'c3',30);
SELECT pg_sleep(5);
SELECT c.relname, a.amname FROM pg_class c LEFT JOIN pg_am a ON a.oid=c.relam WHERE c.relname LIKE 'doc_orders%' ORDER BY 1;

\echo '== 2. 方式二：create_sync，并测试重复调用 =='
CREATE TABLE doc_customers (id int PRIMARY KEY, name text);
INSERT INTO doc_customers SELECT g, 'n'||g FROM generate_series(1,5) g;
SELECT lake_sync.create_sync('doc_customers'::regclass);
SELECT lake_sync.create_sync('doc_customers'::regclass, 'duckdb');  -- 期望报 already exists
SELECT heap_table_oid::regclass, iceberg_table_oid::regclass, sync_state, mirror_storage_type FROM lake_sync.sync_tables ORDER BY 1::text;

\echo '== 3. force_sync =='
INSERT INTO doc_orders SELECT g,'cust'||g,g*10,now() FROM generate_series(100,1099) g;
SELECT lake_sync.force_sync('doc_orders'::regclass);
SELECT 'heap' src, count(*) FROM doc_orders UNION ALL SELECT 'mirror', count(*) FROM doc_orders_duckdb_sync;

\echo '== 4. pause / resume =='
SELECT lake_sync.pause_sync('doc_orders'::regclass);
INSERT INTO doc_orders VALUES (9999,'paused_row',99.99,now());
SELECT 'heap' src, count(*) FROM doc_orders UNION ALL SELECT 'mirror', count(*) FROM doc_orders_duckdb_sync;
SELECT lake_sync.resume_sync('doc_orders'::regclass);
SELECT table_name, sync_state FROM lake_sync.sync_status WHERE table_name='doc_orders';
SELECT * FROM pg_catalog.sync_status;  -- 1.12 起可用（G2）

\echo '== 5. reset_sync =='
SELECT lake_sync.reset_sync('doc_orders'::regclass::oid);
SELECT lake_sync.force_sync('doc_orders'::regclass::oid);
SELECT 'heap' src, count(*) FROM doc_orders UNION ALL SELECT 'mirror', count(*) FROM doc_orders_duckdb_sync;

\echo '== 6. rebuild_sync_tables / get_sync_lag =='
SELECT * FROM lake_sync.rebuild_sync_tables('duckdb');
SELECT lake_sync.force_sync('doc_orders'::regclass);
SELECT lake_sync.get_sync_lag('doc_orders'::regclass::oid) AS orders_lag, lake_sync.get_sync_lag('doc_customers'::regclass::oid) AS customers_lag;
SELECT * FROM lake_sync.sync_status ORDER BY table_name;

\echo '== 7. 路由 EXPLAIN =='
SET lake_sync.auto_routing_enabled = on;
EXPLAIN (COSTS OFF) SELECT * FROM doc_orders WHERE o_id = 1;
EXPLAIN (COSTS OFF) SELECT * FROM doc_orders WHERE o_id > 1;
EXPLAIN (COSTS OFF) SELECT count(*) FROM doc_orders;
SET pg_lake_table.enable_full_query_pushdown = off;
EXPLAIN (COSTS OFF) SELECT count(*) FROM doc_orders;
RESET pg_lake_table.enable_full_query_pushdown;
RESET lake_sync.auto_routing_enabled;
EXPLAIN (COSTS OFF) SELECT count(*) FROM doc_orders;

\echo '== 8. routing_debug =='
SET lake_sync.auto_routing_enabled = on;
SET lake_sync.routing_debug = on;
SET client_min_messages = 'DEBUG1';
SELECT count(*) FROM doc_orders WHERE o_id > 100;
RESET ALL;

\echo '== 9. 清理 =='
SELECT lake_sync.drop_sync('doc_orders'::regclass);
SELECT lake_sync.drop_sync('doc_customers'::regclass);
DROP TABLE IF EXISTS doc_orders, doc_customers CASCADE;
SELECT count(*) AS remaining_sync_tables FROM lake_sync.sync_tables;
