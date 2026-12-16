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
  - 验证：`reset_sync` 后客户端能看到 `Sync reset completed ...`。

- [ ] **D3 `rebuild_sync_tables` 的 NOTICE 和汇总行**
  - 文档：每张表两条 NOTICE，最后 `invalidate complete: N invalidated, 0 skipped, 0 failed`。
  - 现状：未核实。

---

## C. 待核实项（只读核对，可能已满足）

- [ ] **C1 状态视图的列**：`schema_name`、`table_name`、`sync_state`、`last_sync_lsn`、`current_wal_lsn`、`last_sync_time`、`sync_lag_seconds`、`created_at`、`replication_slot_name`、`publication_name`
- [ ] **C2 `lake_sync.sync_tables` 的列**：`heap_table_oid`、`iceberg_table_oid`、`sync_state`、`mirror_storage_type`、`last_sync_time`、`last_sync_lsn`（文档的 heap/镜像对照 SQL 和表类型汇总视图要用）
- [ ] **C3 `sync_state` 取值**：`INITIALIZING`（全量导入阶段出现）、`ACTIVE`、`PAUSED`、`ERROR`
- [ ] **C4 ERROR 恢复路径**：`resume_sync` 能重启 apply 并重试上一批；仍失败则 `reset_sync`
- [ ] **C5 `create_sync` 的 5 个步骤**：建镜像、按需设置 REPLICA IDENTITY、锁 heap 全量导入、加入复制槽和 publication、状态迁到 ACTIVE
- [ ] **C6 无主键表**：有 UPDATE / DELETE 时是否自动处理 `REPLICA IDENTITY FULL`，还是报错或警告
- [ ] **C7 T02~T04 输出**：`USING sync` 新建、`create_sync` 的 1 参和 2 参、`sync_tables` 的列和状态（只看过报错行，没逐条核对）
- [ ] **C8 路由规则**：
  - 等值条件 + 索引列走 heap
  - 范围条件 / 无 WHERE / 全表扫描走 mirror
  - 聚合走 mirror
  - 多表 JOIN 且带谓词走 mirror
  - 所有 INSERT / UPDATE / DELETE 始终走 heap
- [ ] **C9 子查询和 CTE**：对每个子查询独立应用路由规则（外层 mirror、内层点查仍可走 heap）
- [ ] **C10 三种开关组合的 EXPLAIN**：
  - A：`auto_routing = on` 且 `full_query_pushdown = on`，得到 `Custom Scan (Query Pushdown)`
  - B：`auto_routing = on` 且 `full_query_pushdown = off`，得到 `Foreign Scan`
  - C：`auto_routing = off`，走 heap
- [ ] **C11 `pg_lake_engine.enable_duckdb_features = off`** 时，路由到 mirror 的查询退回普通 `Foreign Scan`
- [ ] **C12 `routing_debug` 日志链路**（`client_min_messages = DEBUG1`）：
  - `found sync table ...`
  - `skipping index for non-equality operator`
  - `routing ... to iceberg table ... (sequential scan preferred)`
  - `query rewritten to use underlying table`
- [ ] **C13 持久化路由开关**：`ALTER DATABASE <库> SET lake_sync.auto_routing_enabled = on`，重新登录后 `SHOW` 为 on
- [ ] **C14 文档里的 7 个 GUC 都存在，且默认值和 context 一致**：`pg_lake_engine.enable_duckdb_features`、`pg_lake_engine.duckdb_replication`、`pg_lake.enabled`、`pg_lake_table.enable_full_query_pushdown`、`pg_lake_table.enable_heap_query_pushdown`、`pg_lake_table.enable_heap_filter_pushdown`、`lake_sync.routing_debug`（T01 查过缺失的 GUC，结果没逐条看）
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
- 本地领先 `origin/main` 的提交未推送（1.12 提交 c6fb113 之后为 5 个）。
