\pset pager off
\set VERBOSITY terse
-- 清理
DO $$ DECLARE r record; BEGIN
  FOR r IN SELECT heap_table_oid::regclass t FROM lake_sync.sync_tables WHERE heap_table_oid::regclass::text LIKE 'doc\_%' LOOP
    PERFORM lake_sync.drop_sync(r.t); END LOOP; END $$;
DROP TABLE IF EXISTS doc_orders, doc_customers, doc_part, doc_tmp, doc_unlogged CASCADE;
DROP FOREIGN TABLE IF EXISTS doc_types, doc_sales, doc_sales_summary, doc_sales_copy CASCADE;
DROP TABLE IF EXISTS doc_types, doc_sales, doc_sales_summary, doc_sales_copy, doc_src CASCADE;

\echo '##T01 SHOW 缺失 GUC（加载后）'
SELECT name, setting FROM pg_settings WHERE name ~ '^(pg_lake|pg_lake_engine|pg_lake_table)\.' ORDER BY 1;

\echo '##T02 USING sync 新建'
CREATE TABLE doc_orders (o_id bigint PRIMARY KEY, o_customer text, o_amount numeric(12,2), o_ts timestamptz DEFAULT now()) USING sync;
SELECT c.relname, a.amname FROM pg_class c LEFT JOIN pg_am a ON a.oid=c.relam WHERE c.relname IN ('doc_orders','doc_orders_duckdb_sync');
INSERT INTO doc_orders VALUES (1,'a',1),(2,'b',2),(3,'c',3);

\echo '##T03 create_sync 已有堆表（1参/2参）+ 重复调用报错'
CREATE TABLE doc_customers (id int PRIMARY KEY, name text);
INSERT INTO doc_customers SELECT g, 'n'||g FROM generate_series(1,10) g;
SELECT lake_sync.create_sync('doc_customers'::regclass);
SELECT lake_sync.create_sync('doc_customers'::regclass, 'duckdb');

\echo '##T04 sync_tables 列 iceberg_table_oid / 状态'
SELECT pg_sleep(3);
SELECT heap_table_oid::regclass, iceberg_table_oid::regclass, sync_state, mirror_storage_type, replication_slot_name, publication_name FROM lake_sync.sync_tables WHERE heap_table_oid::regclass::text LIKE 'doc\_%' ORDER BY 1::text;

\echo '##T05 force_sync 返回值 + 行数一致'
INSERT INTO doc_orders SELECT g,'cust'||g,g*10,now() FROM generate_series(100,1099) g;
SELECT lake_sync.force_sync('doc_orders'::regclass);
SELECT 'heap' src, count(*) FROM doc_orders UNION ALL SELECT 'mirror', count(*) FROM doc_orders_duckdb_sync;

\echo '##T06 pause_sync'
SELECT lake_sync.pause_sync('doc_orders'::regclass);
SELECT sync_state FROM lake_sync.sync_tables WHERE heap_table_oid='doc_orders'::regclass;
INSERT INTO doc_orders VALUES (9999,'paused_row',99.99,now());
SELECT pg_sleep(3);
SELECT 'heap' src, count(*) FROM doc_orders UNION ALL SELECT 'mirror', count(*) FROM doc_orders_duckdb_sync;

\echo '##T07 resume_sync'
SELECT lake_sync.resume_sync('doc_orders'::regclass);
SELECT lake_sync.force_sync('doc_orders'::regclass);
SELECT sync_state FROM lake_sync.sync_tables WHERE heap_table_oid='doc_orders'::regclass;
SELECT 'heap' src, count(*) FROM doc_orders UNION ALL SELECT 'mirror', count(*) FROM doc_orders_duckdb_sync;

\echo '##T08 reset_sync（文档用 ::oid 调用）'
SELECT lake_sync.reset_sync('doc_orders'::regclass::oid);
SELECT lake_sync.force_sync('doc_orders'::regclass::oid);
SELECT 'heap' src, count(*) FROM doc_orders UNION ALL SELECT 'mirror', count(*) FROM doc_orders_duckdb_sync;

\echo '##T09 get_sync_lag'
SELECT lake_sync.get_sync_lag('doc_orders'::regclass::oid) o, lake_sync.get_sync_lag('doc_customers'::regclass::oid) c;

\echo '##T10 路由：点查/范围/聚合/关闭'
SET lake_sync.auto_routing_enabled = on;
EXPLAIN (COSTS OFF) SELECT * FROM doc_orders WHERE o_id = 1;
EXPLAIN (COSTS OFF) SELECT * FROM doc_orders WHERE o_id > 1;
EXPLAIN (COSTS OFF) SELECT count(*) FROM doc_orders;
EXPLAIN (COSTS OFF) SELECT o.o_id FROM doc_orders o JOIN doc_customers c ON c.id=o.o_id WHERE o.o_id > 1;
EXPLAIN (COSTS OFF) UPDATE doc_orders SET o_amount = 1 WHERE o_id > 1000;
\echo '##T11 组合 B：full_query_pushdown off'
SET pg_lake_table.enable_full_query_pushdown = off;
EXPLAIN (COSTS OFF) SELECT count(*) FROM doc_orders;
RESET pg_lake_table.enable_full_query_pushdown;
\echo '##T12 routing_debug'
SET lake_sync.routing_debug = on; SET client_min_messages = debug1;
SELECT count(*) FROM doc_orders WHERE o_id > 100;
RESET client_min_messages; RESET lake_sync.routing_debug;
\echo '##T13 组合 C：routing off'
RESET lake_sync.auto_routing_enabled;
EXPLAIN (COSTS OFF) SELECT count(*) FROM doc_orders;
SELECT o_id, o_customer, o_amount FROM doc_orders WHERE o_id = 100;
\echo '##T14 直接查镜像聚合'
EXPLAIN (COSTS OFF) SELECT o_customer, sum(o_amount) t FROM doc_orders_duckdb_sync GROUP BY 1 ORDER BY 2 DESC LIMIT 5;
SELECT o_customer, sum(o_amount) t FROM doc_orders_duckdb_sync GROUP BY 1 ORDER BY 2 DESC LIMIT 5;

\echo '##T15 约束：TEMP/UNLOGGED/分区子表'
CREATE TEMP TABLE doc_tmp (id int primary key);
SELECT lake_sync.create_sync('doc_tmp'::regclass);
CREATE UNLOGGED TABLE doc_unlogged (id int primary key);
SELECT lake_sync.create_sync('doc_unlogged'::regclass);
CREATE TABLE doc_part (id int, primary key(id)) PARTITION BY RANGE (id);
CREATE TABLE doc_part_1 PARTITION OF doc_part FOR VALUES FROM (0) TO (100);
SELECT lake_sync.create_sync('doc_part_1'::regclass);
SELECT lake_sync.create_sync('doc_part'::regclass);

\echo '##T16 列存表类型'
CREATE TABLE doc_types (c_int integer, c_bigint bigint, c_num numeric(12,2), c_text text, c_ts timestamp, c_tstz timestamptz, c_bool boolean, c_bytea bytea, c_json json, c_jsonb jsonb, c_uuid uuid, c_arr_int int[], c_arr_text text[]) USING duckdb;
INSERT INTO doc_types VALUES (1,9999999999,3.14,'hello','2026-07-22 10:00:00','2026-07-22 10:00:00+08',true,'\xdeadbeef','{"a":1}','{"a":1}','11111111-1111-1111-1111-111111111111',ARRAY[1,2,3],ARRAY['x','y']);
SELECT * FROM doc_types;
\echo '##T17 列存 DML/DDL/CTAS/LIKE'
CREATE TABLE doc_sales (id int, product text, price numeric) USING duckdb;
INSERT INTO doc_sales VALUES (1,'apple',1.5),(2,'banana',2.3);
SELECT * FROM doc_sales ORDER BY id;
CREATE TABLE doc_sales_summary USING duckdb AS SELECT product, sum(price*100) AS total FROM doc_sales GROUP BY product;
SELECT * FROM doc_sales_summary ORDER BY product;
CREATE TABLE doc_sales_copy (LIKE doc_sales) USING duckdb;
ALTER TABLE doc_sales RENAME COLUMN product TO product_name;
ALTER TABLE doc_sales ADD COLUMN amount int;
ALTER TABLE doc_sales ADD COLUMN status text DEFAULT 'active';
ALTER TABLE doc_sales ALTER COLUMN price TYPE numeric(10,2);
UPDATE doc_sales SET price = 2 WHERE product_name = 'apple';
DELETE FROM doc_sales WHERE product_name = 'banana';
SELECT * FROM doc_sales ORDER BY id;
TRUNCATE doc_sales;
INSERT INTO doc_sales (id, product_name, price) SELECT 5,'x',1;
SELECT count(*) FROM doc_sales;
ALTER TABLE doc_sales DROP COLUMN amount;
\echo '##T18 UPDATE 不可下推报错'
CREATE TABLE doc_src (id int, p numeric);
INSERT INTO doc_src VALUES (5, 9);
UPDATE doc_sales s SET price = (SELECT p FROM doc_src WHERE doc_src.id = s.id);
\echo '##T19 relkind 识别'
SELECT c.relname, c.relkind, COALESCE(a.amname,'-') FROM pg_class c LEFT JOIN pg_am a ON a.oid=c.relam WHERE c.relname IN ('doc_sales','doc_orders','doc_orders_duckdb_sync','doc_src') ORDER BY 1;

\echo '##T20 rebuild_sync_tables(duckdb)'
SELECT * FROM lake_sync.rebuild_sync_tables('duckdb');
SELECT pg_sleep(5);
SELECT lake_sync.force_sync('doc_orders'::regclass);
SELECT heap_table_oid::regclass, sync_state FROM lake_sync.sync_tables ORDER BY 1::text;
SELECT 'heap' src, count(*) FROM doc_orders UNION ALL SELECT 'mirror', count(*) FROM doc_orders_duckdb_sync;
\echo '##T21 复制槽'
SELECT slot_name, active FROM pg_replication_slots;

\echo '##T99 清理'
DO $$ DECLARE r record; BEGIN
  FOR r IN SELECT heap_table_oid::regclass t FROM lake_sync.sync_tables WHERE heap_table_oid::regclass::text LIKE 'doc\_%' LOOP
    PERFORM lake_sync.drop_sync(r.t); END LOOP; END $$;
DROP TABLE IF EXISTS doc_orders, doc_customers, doc_part, doc_unlogged, doc_src CASCADE;
DROP FOREIGN TABLE IF EXISTS doc_types, doc_sales, doc_sales_summary, doc_sales_copy CASCADE;
SELECT count(*) leftover FROM lake_sync.sync_tables WHERE heap_table_oid::regclass::text LIKE 'doc\_%';
