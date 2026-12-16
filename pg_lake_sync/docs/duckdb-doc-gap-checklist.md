# DuckDB 加速功能对齐清单

- 对照文档：`/Users/user/Downloads/DuckDB 加速功能.md`
- 对照对象：`pg_lake_sync`（仓库当前代码 + 远端 `pglake_test` 实测）
- 建立日期：2026-12-16
- 用法：每项补完并验证通过后，把 `[ ]` 改成 `[x]`，并在「验证」一栏写上测试文件或命令。全部勾选即视为与文档对齐。
- 说明：编号 G 是已确认的缺口，D 是行为差异（需要决定是否对齐），C 是待核实项（可能已经满足，也可能是缺口），OK 是已验证对齐的项。

---

## G. 已确认缺口

- [ ] **G1 共享复制槽池**
  - 文档：同步表共用复制槽池（如 `sync_pool_slot_5_0`、`sync_pool_pub_5_0`），预留 10~16 个槽即可；每个 database 共用 1 个 apply worker。
  - 现状：每张表一个槽（`lake_sync_<oid>`），测试时 4 张表占 4 个槽。
  - 影响：表多了会占满 `max_replication_slots`；`sync_status` 里 `replication_slot_name` / `publication_name` 的含义与文档不同。
  - 验证：创建 20 张以上同步表，`pg_replication_slots` 数量远小于表数；`reset_sync` 输出 `Shared replication slot ... is not advanced by single-table reset_sync`。

- [x] **G2 `pg_catalog.sync_status` 视图**（已在 1.12 补上，提交 c6fb113）
  - 文档：监控 SQL、Q1、Q2、`pause_sync` / `resume_sync` 示例都用 `pg_catalog.sync_status`。
  - 原状：只有 `lake_sync.sync_status`，服务端日志出现 `relation "pg_catalog.sync_status" does not exist`。
  - 做法：升级脚本 `pg_lake_sync--1.11--1.12.sql` 在 `pg_catalog` 里建视图，作为扩展成员，`PUBLIC` 可 `SELECT`。
  - 验证：`test/doc_g2_g3.sql`（列与 `lake_sync.sync_status` 一致、行数一致、`allow_system_table_mods` 已恢复为 off）；`test/doc_alignment.sql` 第 39 行返回 3 行。列的逐项核对仍见 C1。

- [x] **G3 `force_sync` 返回 boolean**（已在 1.12 改好，提交 c6fb113）
  - 文档：成功返回 `t`（`SELECT lake_sync.force_sync('orders'::regclass);`）。
  - 原状：返回 void，值列为空（T05 输出）。
  - 做法：升级脚本里 DROP 后重建，返回 `boolean`，成功时 `RETURN true`。
  - 验证：`test/doc_g2_g3.sql`、`test/doc_alignment.sql`、`test/force_sync_page_boundary.sql`、`test/rebuild_sync_multi.sql` 里 `force_sync` 都返回 `t`。
  - 未验证：`force_sync` 是函数，没有单独的存储过程（CALL）版本，所以原清单里“CALL 是否兼容”这一项没有单独测。

- [ ] **G4 列存表 `USING duckdb`（属于 pg_lake_table，不在 pg_lake_sync 内）**
  - 排查结论（2026-12-16，只读）：**当前版本没有 `duckdb` 表访问方法，不是部署问题。** 下面 11 个子项在当前版本里都无法按文档的写法测，所以都没打勾。
    - 远端 `pg_am` 里只有 `iceberg` 和 `pg_lake_iceberg` 两个表访问方法，都指向 `lake_iceberg.pg_lake_iceberg_am_handler`，没有 `duckdb`。`CREATE TABLE ... USING duckdb` 报 `access method "duckdb" does not exist`。
    - 远端源码 `/data/build/pg_lake`（`a573f203`，2026-12-14）全目录搜 `CREATE ACCESS METHOD`，只有 `iceberg` 和 `pg_lake_iceberg`。`access_method.c` 的注释写着当前只支持 `pg_lake_iceberg`。
    - 扩展和库文件齐全：`pg_lake`、`pg_lake_table`、`pg_lake_iceberg` 等是 3.8，`pg_lake_sync` 是 1.12，不存在漏装或漏升级。
    - DuckDB 在源码里只是查询下推的执行引擎（EXPLAIN 里的 `Engine: DuckDB`），不是表的存储方式。
    - 镜像表的建表语句写死了 `USING iceberg`，`mirror_storage = 'duckdb'` 只影响 `sync_tables.mirror_storage_type` 这一列。
  - 未验证：只查了这一个检出版本，没有查其他分支或上游。文档描述的可能是别家云厂商自己的功能，这只是推测，没有核实。
  - 需要决定：文档里的列存表一章是删掉、改成 `USING iceberg` 的写法，还是在 pg_lake_table 里补上 `duckdb` 访问方法。
  - 现状：远端 `access method "duckdb" does not exist`，T16、T17、T18 没测成，T20 里的 `doc_sales` 报错也由它引起。
  - 先要弄清：是远端没装 `pg_lake_table`，还是版本不含该访问方法。
  - 子项：
    - [ ] G4.1 `CREATE EXTENSION pg_lake CASCADE` 后 `USING duckdb` 可用
    - [ ] G4.2 数据类型：smallint / integer / bigint / real / double / numeric(p,s) / text / varchar(n) / char(n) / boolean / date / time / timestamp / timestamptz / bytea / json / jsonb / uuid / 一维数组（int[]、bigint[]、text[]、numeric[]、varchar[]）
    - [ ] G4.3 CTAS：`CREATE TABLE ... USING duckdb AS SELECT ...`
    - [ ] G4.4 `CREATE TABLE ... (LIKE ...) USING duckdb`
    - [ ] G4.5 INSERT（单行、多行、`INSERT ... SELECT`）与 `COPY ... FROM`
    - [ ] G4.6 UPDATE / DELETE
    - [ ] G4.7 UPDATE / DELETE 不能整条下推时报 `require full query pushdown`（相关子查询、不可下推函数、`WITH ... UPDATE`）
    - [ ] G4.8 DDL：RENAME COLUMN / ADD COLUMN / ADD COLUMN DEFAULT / ALTER COLUMN TYPE
    - [ ] G4.9 `TRUNCATE` + `INSERT ... SELECT` 全量刷新
    - [ ] G4.10 `pg_class` 中 `relkind = 'f'`、`amname` 为空
    - [ ] G4.11 EXPLAIN 第一行为 `Custom Scan (Query Pushdown)`、`Engine: DuckDB`
  - 验证：T16~T18、T20 在远端无 `doc_sales` / `doc_types` 报错。

---

## D. 行为差异（需要决定是否对齐）

- [ ] **D1 `rebuild_sync_tables` 的执行方式**
  - 文档：异步失效，立即返回 `rows_imported = 0`，`status = ok: invalidated, bgworker signaled`，并打印 `invalidating DuckDB mirror for ...` 的 NOTICE。
  - 现状：同步重建，返回真实行数和 `rebuilt`（T20：demo 100000 行等）。
  - 决定：[ ] 改成和文档一致　[ ] 保留现状，并在文档里注明差异

- [ ] **D2 `reset_sync` 的 NOTICE**
  - 文档：先 `Shared replication slot ... is not advanced by single-table reset_sync`，再 `Sync reset completed for table with OID <oid>`。
  - 现状：T08 输出里没有看到这两条（第一条依赖 G1）。
  - 核对（2026-12-16）：`reset_sync_proc` 里有 `Sync reset completed for table with OID ...` 的 NOTICE。但 `reset_sync` 通过 `run_task` 交给 worker 执行，客户端看不到很可能是因为 NOTICE 发在 worker 会话里。这是推断，没实测；`resume_sync` 在当前会话里直接执行，所以能看到它的 NOTICE。
  - 验证：`reset_sync` 后客户端能看到 `Sync reset completed ...`。

- [ ] **D3 `rebuild_sync_tables` 的 NOTICE 和汇总行**
  - 文档：每张表两条 NOTICE，最后 `invalidate complete: N invalidated, 0 skipped, 0 failed`。
  - 现状：未核实。

---

## C. 待核实项（只读核对，可能已满足）

- [x] **C1 状态视图的列**：`schema_name`、`table_name`、`sync_state`、`last_sync_lsn`、`current_wal_lsn`、`last_sync_time`、`sync_lag_seconds`、`created_at`、`replication_slot_name`、`publication_name`
  - 核对（2026-12-16）：远端 `pg_lake_sync` 1.12 上，`lake_sync.sync_status` 和 `pg_catalog.sync_status` 都是这 10 列，名称、顺序一致，`sync_lag_seconds` 为 integer。
- [x] **C2 `lake_sync.sync_tables` 的列**：`heap_table_oid`、`iceberg_table_oid`、`sync_state`、`mirror_storage_type`、`last_sync_time`、`last_sync_lsn`（文档的 heap/镜像对照 SQL 和表类型汇总视图要用）
  - 核对（2026-12-16）：这 6 列都存在。`iceberg_table_oid` 是 `mirror_table_oid` 的生成列（1.4 加的兼容列），`mirror_storage_type` 默认 `duckdb`。
- [x] **C3 `sync_state` 取值**：`INITIALIZING`（全量导入阶段出现）、`ACTIVE`、`PAUSED`、`ERROR`
  - 核对（2026-12-16）：`sync_tables` 的 CHECK 约束正好是这 4 个值。`INITIALIZING` 在 `create_sync` 和 `reset_sync` 的全量导入期间设置。远端当前只有 1 行 `ACTIVE`，其余 3 个值是靠代码和约束确认的，这次没有实测出现。
- [ ] **C4 ERROR 恢复路径**：`resume_sync` 能重启 apply 并重试上一批；仍失败则 `reset_sync`
  - 已核对（只读代码，2026-12-16）：`resume_sync` 把 `PAUSED` 或 `ERROR` 改回 `ACTIVE` 并清空 `error_message`，不是这两种状态则报错；它不直接重启 apply，由 worker 下一轮接手。`reset_sync` 会重建复制槽、清空镜像、全量重灌，完成后回到 `ACTIVE`。
  - 未验证：“重试上一批”（推断成功后才推进复制槽，没看代码）；ERROR 状态下 `resume_sync` 后能否真正追平，需要构造一次 apply 失败来实测。
- [ ] **C5 `create_sync` 的 5 个步骤**：建镜像、按需设置 REPLICA IDENTITY、锁 heap 全量导入、加入复制槽和 publication、状态迁到 ACTIVE
  - 已核对（只读远端函数定义，2026-12-16）：实际顺序是检查（TEMP、UNLOGGED、分区子表、主键、`wal_level`）→ 建 publication 并写入 `INITIALIZING` 行 → 建复制槽 → 建镜像并 `INSERT ... SELECT` 全量导入 → 改为 `ACTIVE` 并设置权限。
  - **和文档的差异：** 没有设置 `REPLICA IDENTITY` 的步骤，导入时也没有锁 heap；靠先建槽再导入衔接增量。需要决定是对齐文档，还是在文档里注明差异。
  - 待确认：镜像建表语句写死 `USING iceberg`，即使 `mirror_storage` 是 `duckdb`。函数体中间被截断，没看全，需要读全后再下结论。
- [x] **C6 无主键表**：有 UPDATE / DELETE 时是否自动处理 `REPLICA IDENTITY FULL`，还是报错或警告
  - 核对（2026-12-16）：`create_sync` 在创建时就报 `table ... needs a primary key to be synced`，不会自动设 `REPLICA IDENTITY FULL`。apply 阶段遇到未变化的 TOAST 值才报错，并提示手动设 `REPLICA IDENTITY FULL`。
  - 未验证：同步建好后再去掉主键的情况。
- [ ] **C7 T02~T04 输出**：`USING sync` 新建、`create_sync` 的 1 参和 2 参、`sync_tables` 的列和状态（只看过报错行，没逐条核对）
  - 已核对（只读定义，2026-12-16）：`create_sync(heap, mirror_storage DEFAULT 'duckdb')`，所以 1 参和 2 参都可用；`sync_tables` 的列见 C2。
  - 未核对：T02~T04 的实际输出，以及 `USING sync` 新建的行为，需要重跑 `test/doc_feature_check.sql` 对应部分。
- [x] **C8 路由规则**：
  - 核对（2026-12-16，远端 `pglake_test`，会话级 `SET lake_sync.auto_routing_enabled = on`，`EXPLAIN (COSTS OFF)`）：全部符合。索引列等值 `o_id = 1` 走 heap（`Index Scan`）。非索引列等值、范围、无 WHERE、聚合、聚合加点查、多表 JOIN 加谓词都走 mirror（`Custom Scan (Query Pushdown)`，引擎 DuckDB）。INSERT 走 heap；范围条件的 UPDATE、DELETE 也走 heap（`Index Scan`）。
  - 等值条件 + 索引列走 heap
  - 范围条件 / 无 WHERE / 全表扫描走 mirror
  - 聚合走 mirror
  - 多表 JOIN 且带谓词走 mirror
  - 所有 INSERT / UPDATE / DELETE 始终走 heap
- [x] **C9 子查询和 CTE**：对每个子查询独立应用路由规则（外层 mirror、内层点查仍可走 heap）
  - 核对（2026-12-16）：符合。子查询：外层范围查询走 mirror（`Foreign Scan`），内层 `doc_customers` 走 heap。CTE：点查走 heap（`Index Only Scan`），外层走 mirror。
  - 未验证：CTE 被 PostgreSQL 内联，等同于子查询，`MATERIALIZED` 写法没测。`doc_customers` 只有 100 行，内层计划是 `Seq Scan`，路由确实是 heap，但没验证到索引扫描路径。
- [x] **C10 三种开关组合的 EXPLAIN**：
  - 核对（2026-12-16，查询 `SELECT count(*) FROM doc_orders`）：符合。auto_routing on + full_query_pushdown on 得到 `Custom Scan (Query Pushdown)`。auto_routing on + full_query_pushdown off 得到 `Foreign Scan`（`Relations: Aggregate on (...)`）。auto_routing off 回到 heap，是 `Aggregate` 加 `Seq Scan`。
  - A：`auto_routing = on` 且 `full_query_pushdown = on`，得到 `Custom Scan (Query Pushdown)`
  - B：`auto_routing = on` 且 `full_query_pushdown = off`，得到 `Foreign Scan`
  - C：`auto_routing = off`，走 heap
- [ ] **C11 `pg_lake_engine.enable_duckdb_features = off`** 时，路由到 mirror 的查询退回普通 `Foreign Scan`
  - **缺口（2026-12-16，不符合）：** 当前版本里没有这个 GUC。`SHOW` 报 `unrecognized configuration parameter`，SET 之后 `pg_settings` 里也查不到。`SET` 不报错，计划不变，仍是 `Custom Scan (Query Pushdown)`，所以这个开关目前没有任何效果。需要决定是补上这个 GUC，还是从文档里删掉。
- [x] **C12 `routing_debug` 日志链路**（`client_min_messages = DEBUG1`）：
  - 核对（2026-12-16）：行为符合，措辞和清单里写的不同。
    - 索引列等值：`found sync table <oid>, routing to heap (index equality lookup)`。
    - 范围查询：`skipping index for non-equality operator`，然后 `mirror preferred: no indexed equality predicate`，最后 `routing <oid> to mirror table <oid> (query rewritten to use mirror table)`。
    - 非索引列等值：`mirror preferred: no indexed equality predicate`，然后 `routing ... to mirror table ...`。
    - 无 WHERE：`mirror preferred: no WHERE clause`，然后 `routing ... to mirror table ...`。
    - 聚合：`mirror preferred: aggregate/group/window/distinct query`，然后 `routing ... to mirror table ...`。
  - 差异：没看到 `sequential scan preferred`，也没有 `iceberg table`、`underlying table` 的字样，实际写的是 `mirror`。清单里的措辞是转述，不是文档原文，文档原话没核对。
  - `found sync table ...`
  - `skipping index for non-equality operator`
  - `routing ... to iceberg table ... (sequential scan preferred)`
  - `query rewritten to use underlying table`
- [x] **C13 持久化路由开关**：`ALTER DATABASE <库> SET lake_sync.auto_routing_enabled = on`，重新登录后 `SHOW` 为 on
  - 核对（2026-12-16，`pglake_test`）：通过。`ALTER DATABASE ... SET` 之后，新连接 `SHOW` 得到 `on`。之后只 `RESET` 这一项，新连接 `SHOW` 回到 `off`，库级配置恢复原样，`session_preload_libraries=pg_lake_sync` 和 `pg_lake_iceberg.default_location_prefix` 没有被动到。
  - 说明：`auto_routing_enabled` 默认是 `off`，路由默认不生效，文档里需要写明。本次只验证了 `SHOW` 的值，没有在这个新连接里再跑 EXPLAIN 看路由是否生效；路由效果由 C8~C10 的会话级 `SET` 验证。
- [ ] **C14 文档里的 7 个 GUC 都存在，且默认值和 context 一致**：
  - 已查存在性（2026-12-16，查 `pg_settings`）：7 个里只有 2 个存在。`pg_lake_table.enable_full_query_pushdown`（默认 on，context user）和 `lake_sync.routing_debug`（默认 off，context user）。
  - **缺口，当前库里不存在的 5 个：** `pg_lake_engine.enable_duckdb_features`、`pg_lake_engine.duckdb_replication`、`pg_lake.enabled`、`pg_lake_table.enable_heap_query_pushdown`、`pg_lake_table.enable_heap_filter_pushdown`。
  - 未核对：已存在的 2 个 GUC 的默认值和 context，没有逐条对照文档。
  - 清单外还有 5 个 `lake_sync.*` GUC：`auto_routing_enabled`（默认 off，user）、`batch_size`（10000，sighup）、`max_lag_seconds`（30，user）、`poll_interval_ms`（1000，sighup）、`route_cache_ttl_ms`（1000，user）。文档里是否提到，没核对。

原清单项：`pg_lake_engine.enable_duckdb_features`、`pg_lake_engine.duckdb_replication`、`pg_lake.enabled`、`pg_lake_table.enable_full_query_pushdown`、`pg_lake_table.enable_heap_query_pushdown`、`pg_lake_table.enable_heap_filter_pushdown`、`lake_sync.routing_debug`（T01 查过缺失的 GUC，结果没逐条看）
- [ ] **C15 `wal_level` 不是 logical 时**：`force_sync` 是报错还是挂住（文档前后说法不一致，先以实测为准）
- [ ] **C16 `force_sync` 阻塞等待追到当前 LSN**，worker 不在时的行为
- [ ] **C17 `get_sync_lag(oid)` 返回 interval**，且能同时查多张表
- [ ] **C18 扩展安装和卸载**：`CREATE EXTENSION pg_lake CASCADE` 依次装上依赖；`lake.version()` 可用；`DROP EXTENSION pg_lake_engine CASCADE` 级联卸载其余扩展
- [ ] **C19 文档里的全库监控 SQL 能原样执行**：列存表清单、全库表类型汇总、延迟超过 60 秒、非 ACTIVE 状态、复制槽占用

---

## OK. 已验证对齐

- [x] `create_sync` 重复调用报 `mirror table public.<t>_duckdb_sync already exists`（远端日志出现 4 次）
- [x] `force_sync` 之后 heap 与 mirror 行数一致（T05：1003 对 1003）
- [x] `pause_sync` 之后 heap 继续写入，mirror 停在原位（T06：1004 对 1003），NOTICE 为 `Sync paused for table with OID ...`，`sync_state = PAUSED`
- [x] `resume_sync` 之后追平（T07：1004 对 1004），NOTICE 为 `Sync resumed for table with OID ...`，`sync_state = ACTIVE`
- [x] `reset_sync` 后再 `force_sync`，行数一致（T08：1004 对 1004）
- [x] `get_sync_lag` 返回 interval（T09）
- [x] `rebuild_sync_tables('duckdb')` 重建了 demo、doc_orders、doc_customers、doc_part 四张表（T20）
- [x] TEMP、UNLOGGED、分区子表被拒绝，并提示对分区父表调用 `create_sync`（T15）
- [x] 镜像命名 `<heap>_duckdb_sync`，镜像 `relkind = 'f'`，heap 侧 `relkind = 'r'` 且为 heap（T19）
- [x] 直接查询镜像表的聚合能返回结果（T14）
- [x] GUC `lake_sync.auto_routing_enabled`、`lake_sync.routing_debug` 存在（代码里已定义）
- [x] `lake_sync.force_sync`、`pause_sync`、`resume_sync`、`reset_sync`、`get_sync_lag`、`create_sync`、`rebuild_sync_tables` 在 SQL 里都有定义

---

## 建议顺序

1. G2 补 `pg_catalog.sync_status`（改动最小，监控 SQL 立即可用）
2. G3 `force_sync` 返回 boolean
3. C1~C7 核对状态视图的列和状态值（只读）
4. C8~C13 补测路由 EXPLAIN 和 `routing_debug`
5. G4 先查清远端为什么没有 `duckdb` 访问方法，再补测列存表
6. D1~D3 决定是否对齐，不对齐的在文档里记下差异
7. G1 评估共享复制槽池的工作量和风险（架构级改动，放最后）

## 其他观察（不在对齐范围内）

- 远端日志里有大量 `pg_lake_iceberg: object store catalog export failed: ... object_store_catalog_location_prefix is not set`（约 4437 条），和同步功能无关，但会让日志变大。
- `demo` 的复制槽 `lake_sync_26647` 显示 `active = f`，同步状态仍是 ACTIVE，尚未确认是不是正常行为。
- 段首页长页头（`page offset 40`）分支还没有真正跑到。
- 本地领先 `origin/main` 的提交尚未推送。
