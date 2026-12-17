# DuckDB 加速功能对齐清单

- 对照文档：`/Users/user/Downloads/DuckDB 加速功能.md`
- 对照对象：`pg_lake_sync`（仓库当前代码 + 远端 `pglake_test` 实测）
- 建立日期：2026-12-16
- 用法：每项补完并验证通过后，把 `[ ]` 改成 `[x]`，并在「验证」一栏写上测试文件或命令。全部勾选即视为与文档对齐。
- 说明：编号 G 是已确认的缺口，D 是行为差异（需要决定是否对齐），C 是待核实项（可能已经满足，也可能是缺口），OK 是已验证对齐的项。
- 勘误：规格文档与实现不一致、以实现为准的地方，统一记在 [`duckdb-doc-errata.md`](duckdb-doc-errata.md)（E1~E23），规格文档本身没有改。

---

## G. 已确认缺口

- [x] **G1 共享复制槽池**（1.15）
  - 文档：同步表共用复制槽池（如 `sync_pool_slot_5_0`、`sync_pool_pub_5_0`），预留 10~16 个槽即可；每个 database 共用 1 个 apply worker。
  - 原状（1.14 及以前）：每张表一个槽（`lake_sync_<oid>`），测试时 4 张表占 4 个槽。
  - 做法（`pg_lake_sync--1.14--1.15.sql` + `src/pg_lake_sync.c`）：
    - 每个库一个共享槽和 publication：`sync_pool_slot_<dboid>_0` / `sync_pool_pub_<dboid>_0`（`publish_via_partition_root = true`），记在新表 `lake_sync.slot_pool`。新增 `lake_sync.change_spool` 和 `sync_tables.spool_lsn`。
    - `create_sync` 用 `ALTER PUBLICATION ... ADD TABLE` 把表加进共享 publication，槽不存在时先建。
    - worker 每轮在池锁下读一次共享槽，按 relid 分给各表。ACTIVE 且拿到表锁的表各自在一个事务里 apply。PAUSED、ERROR、INITIALIZING 的表，被 `force_sync` / `reset_sync` 占着的表，以及本轮 apply 失败的表，本轮变更写进 `change_spool`；恢复 apply 时先重放 spool。本轮记入 `slot_pool.consumed_lsn` 并提交后，再另起事务推进共享槽。
    - 对池成员 `force_sync`：跑一轮，本表 apply，其它表的变更 spool，由 worker 稍后 apply。
    - 1.14 及以前同步的表升级后继续用自己的槽；`reset_sync` 把它迁到共享槽，并删掉旧槽和旧 publication。
    - `drop_sync` / `DROP TABLE` 只把表移出共享 publication；卸载时 DDL 钩子会读 `slot_pool`，把共享槽和 publication 一起删掉。
    - 同时修正：已 apply 的变更改为按事务跳过。Begin 消息里提交记录的 LSN 小于 `last_sync_lsn` 的整个事务跳过。原来按单条变更的 LSN 比较，而事务的第一条变更可能正好从上一次提交结束的位置开始，会漏掉这一行。
  - 验证（本地 PG 16.15 + pg_lake 3.8）：
    - `test/runtime_verify_slot_pool.sql`（`pls_d1`，1.14 → 1.15 升级后）8 段全部通过：22 张表只占 1 个槽、1 个 publication；暂停表的变更进 spool，其它表照常 apply，`resume_sync` 后重放完 spool 为 0；`force_sync` 一张表后，它读到的其它表的变更随后由 worker apply；`reset_sync` 的 NOTICE 与文档一致；ERROR 表的变更保存在 spool，`reset_sync` 恢复；`drop_sync` / `DROP TABLE` 后仍只有 1 个槽，其余表照常同步；分区表（含跨分区 UPDATE）。结束时 `confirmed_flush_lsn = consumed_lsn`，spool 为 0，服务端日志无新 ERROR/WARNING。
    - `test/runtime_verify_pool_upgrade.sql`（新库 `pls_up14`：装 1.14，建旧式每表槽同步，升级到 1.15，`reset_sync` 迁移）通过：旧槽和旧 publication 已删，迁移后增量同步正常。
    - 已有回归（`runtime_verify_nopk_replica_full`、`concurrent_create_sync`、`column_mapping`、`rebuild_sync_multi`、`drop_extension`）在新的 1.15 库上重跑全部通过。`drop_extension` 的计数改为同时统计 `sync_pool_*`。
  - 差异：每个库只用一个池槽（`_0`），不会按表数扩成多个。
  - 容量测试（1.18，2026-12-17，本地 PG 16.15，`test/capacity_sync_tables.sh`，不改服务器设置）：N=100 和 N=500 都 PASS，全程只有 1 个池槽、0 个旧式槽，没有表离开 ACTIVE。
    - N=100：create_sync 共 4.20 秒（每表 0.04 秒）；32000 条变更在最后一次写入后 19.28 秒追平；spool 最大 0，`sync_lag_seconds` 最大 10；heap = 镜像，共 18003 行；空闲时单行延迟约 1 秒。
    - N=500：create_sync 共 19.59 秒（每表 0.04 秒）；160000 条变更 96.26 秒追平；spool 最大 0，lag 最大 14；heap = 镜像，共 90003 行；空闲时单行延迟约 1 秒。
    - 两次吞吐都约 1660 条变更/秒，随总变更数线性增长，和表数无关。瓶颈是单个 worker 逐表写镜像，不是读槽；多个槽也还是由同一个 worker 串行 apply，所以不做多槽池。结论见勘误 E1。
  - 崩溃窗口（2026-12-17）：`test/runtime_verify_crash_window.sql` 分两阶段运行。第 1 阶段持有池锁，不让 worker 推进槽，对池成员 `cw_a` 执行 `apply_changes`（只跑一轮，不推进槽）。这时 `consumed_lsn` 是 0/518AD7D0，大于槽的 0/518A5700，`cw_b` 有 100 条变更在 spool 里。然后 `kill -9` 自己的后端，服务器进入崩溃恢复。第 2 阶段先确认恢复确实发生（UNLOGGED 标记表为空），且 `consumed_lsn` 没有回退。worker 重读同一批后，两张表都是 0/0，spool 为空，槽推进到不低于崩溃前的 `consumed_lsn`，后续增量也是 0/0。本地 PG 16.15 PASS。远端 PG 18.3（1.18，经批准故意崩溃一次）也 PASS：第 1 阶段 `consumed_lsn` 0/4B7440F8 大于槽的 0/4B73C090，`cw_b` 有 100 条变更在 spool 里，psql 按预期断开（exit 2）；第 2 阶段确认发生了崩溃恢复，两张表 0/0，spool 为空，后续增量 0/0。服务器日志里有 signal 9、`all server processes terminated; reinitializing` 和 `redo done`，PANIC 为 0。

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

- [ ] **G4 列存表 `USING duckdb`**（1.15 实现主体，1.17 补上 Q3 的整条下推检查，1.18 对新建的列存表解决差异 2、4。1.18 之前建的表列类型不变，镜像存储也仍是 Iceberg，所以总项不勾）
  - 实现（`src/ddl_hook.c`，没有改 pg_lake）：pg_lake_sync 最后加载，它的 ProcessUtility 钩子先于 pg_lake_table 的钩子执行。钩子把 `CREATE TABLE ... USING duckdb` 和 `CREATE TABLE ... USING duckdb AS SELECT` 的访问方法改写成 `iceberg`，表因此成为 pg_lake iceberg 表（`relkind = 'f'`），查询走 DuckDB 整查询下推。只在 pg_lake_table 已安装、且不在恢复模式时改写；普通 `CREATE TABLE` 不受影响。TEMP、UNLOGGED 由 pg_lake_table 拒绝。
  - 差异（1 经复核不是缺口，3 在 1.17 已对齐，2、4 在 1.18 对新建的列存表对齐；pg_lake_table 本身没有改）：
    1. （复核，2026-12-17）`ALTER COLUMN ... TYPE` 只拒绝非提升的改法。Iceberg 的类型提升可以执行：numeric(8,2)→(10,2)、int→bigint 都成功；收窄到 numeric(9,2) 会报 `not supported`（第 5 段）。
    2. （1.18 对新建表已对齐）1.18 起 pg_lake_sync 先把不带精度的 `numeric` 改写成 `numeric(38,9)`，与 pg_lake 的默认精度一致，结果是精确值；`lake_sync.column_store_exact_numeric = off` 时恢复下面的旧行为。原记录：不带精度的 `numeric` 被转成 double precision，并打 NOTICE。CTAS 里 `n * 2` 这样的表达式列也算在内。文档 CTAS 例子的合计因此显示为 `229.99999999999997`，文档里是 `200.000`。
    3. （1.17 已对齐）T18 的相关子查询 UPDATE 原来能正常执行，文档 Q3 说它应该报 `require full query pushdown`。现在 1.17 起建的列存表会报这个错，见 G4.7；1.17 之前建的表没有登记，行为不变。
    4. （1.18 对新建表已对齐）1.18 起 `char(n)` 列改写成 `varchar(n)`，并打 NOTICE。值不再补空格，`WHERE c = 'xy'` 的结果与 heap 一致；`lake_sync.column_store_char_as_varchar = off` 时恢复下面的旧行为。原记录：`char(n)` 值带尾部空格存储（`octet_length = 3`），DuckDB 把 bpchar 当普通 VARCHAR。下推后 `WHERE c = 'xy'` 匹配 0 行（heap 是 1 行），`c::text` 结果是 `[xy ]`（PostgreSQL 是 `[xy]`）。`enable_full_query_pushdown = off` 时过滤仍下推到 Parquet 扫描，结果同样是 0 行。`rtrim(c) = 'xy'` 结果正确。同步表不受影响，见 C21。`test/runtime_verify_using_duckdb.sql` 第 2b 段用 `rtrim(c)` 比较，并打印这两处差异（`known_gap_char_*`）。
  - 下面 2026-12-16 的排查结论是实现之前的记录：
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
    - [x] G4.1 `CREATE EXTENSION pg_lake CASCADE` 后 `USING duckdb` 可用
    - [x] G4.2 数据类型（第 2、2b 段，逐列往返一致；不带精度的 `numeric` 见剩余差异 2）：smallint / integer / bigint / real / double / numeric(p,s) / text / varchar(n) / char(n) / boolean / date / time / timestamp / timestamptz / bytea / json / jsonb / uuid / 一维数组（int[]、bigint[]、text[]、numeric[]、varchar[]）
    - [x] G4.3 CTAS：`CREATE TABLE ... USING duckdb AS SELECT ...`
    - [x] G4.4 `CREATE TABLE ... (LIKE ...) USING duckdb`
    - [x] G4.5 INSERT（单行、多行、`INSERT ... SELECT`）与 `COPY ... FROM`
    - [x] G4.6 UPDATE / DELETE
    - [x] G4.7 UPDATE / DELETE 不能整条下推时报 `require full query pushdown`（相关子查询、不可下推函数、`WITH ... UPDATE`）。1.17 实现（`src/router.c` 的 `column_store_require_pushdown`，登记表 `lake_sync.column_store_tables`）。会报错的情况：heap 相关子查询、`DELETE ... IN (heap 子查询)`、PL/pgSQL 函数、带数据修改 CTE 的语句、`WITH` 里的 UPDATE/DELETE。不报错的情况：参数、常量、`now()`、`UPDATE ... FROM` 另一张 lake 表；iceberg 表和 heap 表不受影响（第 9 段）。
    - [x] G4.8 DDL：RENAME COLUMN / ADD COLUMN / ADD COLUMN DEFAULT / ALTER COLUMN TYPE。前三种和 DROP COLUMN 通过（第 5 段）；ALTER COLUMN TYPE 只支持类型提升（差异 1），numeric(8,2)→(10,2)、int→bigint 通过
    - [x] G4.9 `TRUNCATE` + `INSERT ... SELECT` 全量刷新
    - [x] G4.10 `pg_class` 中 `relkind = 'f'`、`amname` 为空
    - [x] G4.11 EXPLAIN 第一行为 `Custom Scan (Query Pushdown)`、`Engine: DuckDB`
  - 验证（本地 PG 16.15 + pg_lake 3.8）：`test/runtime_verify_using_duckdb.sql` 在新库（`CREATE EXTENSION pg_lake CASCADE`）上运行，exit 0，所有 ok 列为 t。覆盖：建表后 `relkind = 'f'`，普通建表仍是 heap；文档列出的数据类型往返；INSERT / UPDATE / DELETE；CTAS；LIKE；ADD COLUMN DEFAULT、RENAME COLUMN、DROP COLUMN；ALTER COLUMN TYPE 被拒；`COPY FROM STDIN`；EXPLAIN 为 `Custom Scan (Query Pushdown)`；TEMP、UNLOGGED 被拒。`doc_feature_check.sql` 的 T16、T17 在新库上不再报 `access method "duckdb" does not exist`。
  - 1.17 验证（本地 PG 16.15 + pg_lake 3.8，2026-12-17）：
    - `test/runtime_verify_using_duckdb.sql` 在新库上 exit 0，第 1~10 段的 ok 列都是 t。5 条 Q3 语句都报 `require full query pushdown`；DROP 后登记行被删除；非超级用户 DROP TABLE 成功。
    - `test/runtime_verify_column_store_upgrade.sql`（1.16 → 1.17）PASS：
      - 1.16 schema 加 1.17 库时，USING duckdb 建表和删表正常，不登记；非超级用户 DROP TABLE 在 1.16 上报 `permission denied for table pending_creates`，升级后成功。
      - 升级前建的列存表行为不变，升级后新建的会登记并检查。
      - 同步表跨升级继续同步，heap = 镜像。
    - 其余运行时脚本对 1.17 库回归通过：column_mapping、nopk_replica_full、routing_*、typmod_incremental、slot_pool、gencols_upgrade、pool_upgrade（1.14 起步）、drop_owned、drop_extension、create_extension_cascade、concurrent_create_sync、slot_busy_drop。
    - 远端 PG 18.3（2026-12-17，经批准安装 1.17 并重启）：
      - Linux 构建没有编译警告，库链接 pg_lake_engine 和 pg_lake_table。
      - 16 个运行时脚本都在临时库里通过：using_duckdb（先执行 `CREATE EXTENSION pg_lake CASCADE`，第 1~10 段 ok 列都是 t，6 条 full pushdown 报错）、column_store_upgrade、column_mapping、nopk_replica_full、routing_*、typmod_incremental、slot_pool、gencols_upgrade、pool_upgrade（1.14 起步）、drop_owned、drop_extension、create_extension_cascade、concurrent_create_sync、slot_busy_drop。
      - `pglake_test` 仍是 1.16，`demo` 为 ACTIVE。重启后日志里没有新的 ERROR 或崩溃。
    - `lake_sync.batch_size = 100`（本地临时设置，测完恢复为 10000）：b9_small_batch 和 n7 跑了两遍，都通过，追平后 heap 和镜像都是 5000 行，没有缺行或重复行。
    - gucs、enable_duckdb_features、crash_window 要改服务器设置或重启，没对 1.17 重跑；已在 1.18 上跑过，见下方「1.18 验证」。
  - 1.18 新增（`pg_lake_sync--1.17--1.18.sql` + `src/ddl_hook.c`）：
    - 列存表类型改写：pg_lake_sync 注册一个 pg_lake utility handler。它最后加载，所以这个 handler 最先执行。建列存表时，不带精度的 `numeric` 改成 `numeric(38,9)`，`char(n)` / `bpchar` 改成 `varchar(n)`，数组同样处理。对显式列、`LIKE`、CTAS 和 `ADD COLUMN` 都生效，每改一列打一条 NOTICE。两个 GUC 都是 USERSET、默认 on，可以分别关闭：`lake_sync.column_store_exact_numeric`、`lake_sync.column_store_char_as_varchar`。同步镜像不受影响。
    - `lake_sync.register_column_store(regclass)` / `unregister_column_store(regclass)`：把 1.17 之前建的列存表登记进 `column_store_tables`，或取消登记，Q3 的整条下推检查随之生效或解除。只接受 `pg_lake_iceberg` 表，拒绝同步镜像；没有变化时返回 false，并让 relcache 失效。对 PUBLIC 撤销了执行权限。
    - 1.18 之前建的列存表，列类型保持原样，差异 2、4 在这些表上仍然存在，要重建才会用新类型。
  - 1.18 验证（本地 PG 16.15 + pg_lake 3.8，2026-12-17）：
    - `test/runtime_verify_using_duckdb.sql` 新库 exit 0，ok 列全部为 t，覆盖三段：第 2b 段 char→varchar（没有补空格，WHERE 匹配行数和 heap 一致，`::text` 一致，GUC off 时恢复旧行为）；新增的第 2c 段 numeric（精确类型、舍入、sum、数组、溢出报错、GUC off）；第 4 段 CTAS 得到精确 numeric。
    - `test/runtime_verify_column_store_118.sql` PASS，覆盖 1.17 → 1.18 升级、register/unregister、跨会话生效、拒绝非 iceberg 表和镜像、ADD COLUMN 改写、镜像不改写、同步表跨升级增量同步。
    - `test/runtime_verify_gucs.sql`（9 个 GUC，含两个新 GUC 为 USERSET、默认 on）、enable_duckdb_features（3 个阶段）、crash_window，都在批准的 ALTER SYSTEM、重启和故意崩溃之后跑过，全部 PASS。
    - 1.18 新库上全部 exit 0，报错都在预期内：16 个运行时回归脚本；doc_alignment、doc_feature_check、doc_g2_g3、force_sync_async_commit、force_sync_page_boundary、rebuild_sync_multi、task_result_cleanup、ddl_add_column_default；runtime_verify_b_items、b6_b7_default_lag、b9_b5、b9_small_batch、n7、n7_boundary。
    - `lake_sync.batch_size = 100`（本地临时设置，测完 RESET 并 reload，auto.conf 已复原）：b9_small_batch 两次 `force_sync(max_rounds=1)` 都报 `force_sync stopped after 1 rounds`（镜像分别 3333/5000 和 5000/5000），不再返回 `t`；n7 没有新的报错。
    - 容量测试见 G1。
    - 远端 PG 18.3（2026-12-17，经批准安装 1.18 并重启）：
      - Linux 构建 exit 0，没有编译警告，库链接 pg_lake_engine 和 pg_lake_table。1.17 的 .so 和 control 备份为 `.bak.20261217152754`。
      - `pglake_test` 从 1.17 升级到 1.18，新增 3 个函数和 2 个 GUC（USERSET、默认 on）都在。`demo` 为 ACTIVE，`force_sync` 返回 t，heap 和镜像都是 100000 行，双向 `EXCEPT ALL` 为 0/0，spool 为 0，启动日志没有 ERROR/FATAL/PANIC。
      - 25 个测试文件在临时库里全部通过：17 个运行时脚本（含 using_duckdb、column_store_118、column_store_upgrade、gencols_upgrade、pool_upgrade），以及 doc_alignment、doc_feature_check、doc_g2_g3、force_sync_async_commit、force_sync_page_boundary、rebuild_sync_multi、task_result_cleanup、ddl_add_column_default。报错都在预期内。远端的 location 前缀只设在 `pglake_test` 的库级别，所以每个临时库要在库级别设置 `pg_lake_iceberg.default_location_prefix`，否则建 iceberg 表时报 `"location" option is required`。
      - 运行期间没有 PANIC 或崩溃，postmaster 没有重启，临时库和测试角色都清理干净，只剩 `pglake_test` 的池槽。
      - 经批准后补跑了 gucs、enable_duckdb_features 和 crash_window，三个都在临时库里 PASS。运行前备份了 `postgresql.auto.conf`。
        - gucs：ok 列全部为 t。`pg_lake.enabled` 和 `pg_lake_engine.duckdb_replication` 关闭期间不 apply，打开后追平；这一步只做 reload，postmaster 没有重启。
        - enable_duckdb_features：三个阶段都 PASS，两次重启都正常。临时库在库级别设置了 `session_preload_libraries = pg_lake_sync`，和 `pglake_test` 一致。RESET 并重启后，`enable_duckdb_features` 和 `enable_full_query_pushdown` 都是 on。
        - crash_window：见上方 G1「崩溃窗口」一条。
        - 全程 PANIC 为 0。新日志里的 FATAL 都是 57P01，是重启时停掉后台 worker 产生的。`object_store_catalog_location_prefix is not set` 这条 WARNING 在重启前的日志里已经有 2643 条，是服务器原有配置，和本次改动无关。
        - 结束后 `postgresql.auto.conf` 和备份一致。`pglake_test` 的 `demo` 为 ACTIVE，100000/100000 行，双向 `EXCEPT ALL` 为 0/0，spool 为 0，临时库都已删除。
  - 未对齐：镜像表仍是 iceberg 外表，`mirror_storage = 'duckdb'` 只写进 `mirror_storage_type` 这一列（见 C5）。

---

## D. 行为差异（需要决定是否对齐）

- [x] **D1 `rebuild_sync_tables` 的执行方式**
  - 文档：异步失效，立即返回 `rows_imported = 0`，`status = ok: invalidated, bgworker signaled`，并打印 `invalidating DuckDB mirror for ...` 的 NOTICE。
  - 原状（1.13 及以前）：同步重建，返回真实行数和 `rebuilt`（T20：demo 100000 行等）。
  - 决定：[x] 改成和文档一致　[ ] 保留现状，并在文档里注明差异
  - 已对齐（1.14）：`rebuild_sync_tables` 把每张表改成 `INITIALIZING`，写入新队列表 `lake_sync.pending_resets`，再调用新函数 `lake_sync.wake_worker()` 设置同步 worker 的 latch（worker 现在以 `application_name = 'pg_lake_sync worker'` 运行，靠它查找），立即返回 `rows_imported = 0`、`ok: invalidated, bgworker signaled`。worker 没在运行时返回 `ok: invalidated, bgworker not running`，任务留在队列里。worker 每轮先处理 `pending_creates`，再处理 `pending_resets`，用现有的 `reset` 任务重建；失败时表进 `ERROR`，`error_message` 以 `rebuild_sync_tables:` 开头。`force_sync` 会先把本表还在排队的重建做掉，所以文档里「重建后马上 `force_sync`」的顺序结果一致。`reset_sync_proc` 完成后删掉本表的队列项，worker 处理前再查一次，避免重复重建。`drop_sync` / `DROP TABLE` 后留下的队列项由 worker 清掉。
  - 验证（新库 `pls_d1`，1.13 → 1.14 升级）：`test/rebuild_sync_multi.sql` 通过（已改为断言 `ok: invalidated%`，并等待 `ACTIVE` 且队列为空），`leftover = 0`。文档顺序：建同步 2000 行 → 再插 500 行 → `rebuild_sync_tables('duckdb')` 返回后状态为 `INITIALIZING`、`queued = t` → UPDATE 100 行 → `force_sync` 打印 `Sync reset completed ...` 并返回 `t`，heap 2500 对 mirror 2500，`EXCEPT ALL` 双向 0 行，状态 `ACTIVE`，队列剩 0。服务端日志没有重建相关的 WARNING。同库上 `runtime_verify_nopk_replica_full.sql` 和 `runtime_verify_concurrent_create_sync.sql` 也通过，结束后无残留复制槽、队列项和同步表。
  - 行为变化：调用方不再能从返回值里拿到导入行数；要等某张表重建完，用 `force_sync` 或看 `sync_state` 回到 `ACTIVE`。`test/doc_alignment.sql`、`test/doc_feature_check.sql` 里 T20 的输出会从 `rebuilt` 变为 `ok: invalidated, ...`。

- [x] **D2 `reset_sync` 的 NOTICE**
  - 文档：先 `Shared replication slot ... is not advanced by single-table reset_sync`，再 `Sync reset completed for table with OID <oid>`。
  - 现状：T08 输出里没有看到这两条（第一条依赖 G1）。
  - 核对（2026-12-16）：`reset_sync_proc` 里有 `Sync reset completed for table with OID ...` 的 NOTICE。但 `reset_sync` 通过 `run_task` 交给 worker 执行，客户端看不到很可能是因为 NOTICE 发在 worker 会话里。这是推断，没实测；`resume_sync` 在当前会话里直接执行，所以能看到它的 NOTICE。
  - 验证：`reset_sync` 后客户端能看到 `Sync reset completed ...`。
  - 原因确认：推断成立。`run_task` 起的 worker 通过 libpq 执行 `CALL ..._proc`，但没装 notice receiver，worker 会话里的 NOTICE 都被丢掉。
  - 已修（`src/task.c`，不改表结构）：worker 收集 NOTICE / INFO / WARNING，任务成功时写进 `task_results.message`（原来成功时这一列为 NULL），调用方读结果后按原级别重新抛出。失败时 `message` 仍是错误信息，处理方式不变。
  - 实测（本地 PG 16.15）：`SELECT lake_sync.reset_sync('public.sync_pk')` 客户端看到 `NOTICE:  Sync reset completed for table with OID 17678`。对无主键表 `create_sync` 看到 `NOTICE:  set REPLICA IDENTITY FULL on table notice_probe`，之后 `force_sync` 为 `t`，heap 3 对 mirror 3。`force_sync(..., 0)` 仍报 `max_rounds must be greater than zero`。
  - 已补（1.15）：池成员执行 `reset_sync` 时，客户端先看到 `NOTICE:  Shared replication slot sync_pool_slot_<dboid>_0 is not advanced by single-table reset_sync`，再看到 `NOTICE:  Sync reset completed for table with OID <oid>`，与文档第 752~753 行一致。迁移 1.14 及以前的旧表时，第一条换成 `table ... moved to shared replication slot ...; replication slot ... dropped`。
  - 验证：`test/runtime_verify_slot_pool.sql` 第 4、5 段；`pglake_test` 上的 `sync_pk` 也输出了这两条。

- [x] **D3 `rebuild_sync_tables` 的 NOTICE 和汇总行**
  - 文档：每张表两条 NOTICE，最后 `invalidate complete: N invalidated, 0 skipped, 0 failed`。
  - 原状：1.7 起的函数版本不打 NOTICE，也没有汇总行。
  - 已对齐（1.14）：每张表 `pg_lake_sync: invalidating DuckDB mirror for <schema>.<table>` 和 `pg_lake_sync: DuckDB mirror invalidated for <schema>.<table>, bgworker signaled`，最后 `pg_lake_sync: invalidate complete: N invalidated, M skipped, K failed`。`iceberg` 镜像写 `Iceberg mirror`；跳过的表打 `skipping ... (state ...)`。按 schema、表名排序。
  - 验证：`pls_d1` 上两张表的输出与文档第 785~794 行格式逐字一致（表名不同）。

---

## C. 待核实项（只读核对，可能已满足）

- [x] **C1 状态视图的列**：`schema_name`、`table_name`、`sync_state`、`last_sync_lsn`、`current_wal_lsn`、`last_sync_time`、`sync_lag_seconds`、`created_at`、`replication_slot_name`、`publication_name`
  - 核对（2026-12-16）：远端 `pg_lake_sync` 1.12 上，`lake_sync.sync_status` 和 `pg_catalog.sync_status` 都是这 10 列，名称、顺序一致，`sync_lag_seconds` 为 integer。
- [x] **C2 `lake_sync.sync_tables` 的列**：`heap_table_oid`、`iceberg_table_oid`、`sync_state`、`mirror_storage_type`、`last_sync_time`、`last_sync_lsn`（文档的 heap/镜像对照 SQL 和表类型汇总视图要用）
  - 核对（2026-12-16）：这 6 列都存在。`iceberg_table_oid` 是 `mirror_table_oid` 的生成列（1.4 加的兼容列），`mirror_storage_type` 默认 `duckdb`。
- [x] **C3 `sync_state` 取值**：`INITIALIZING`（全量导入阶段出现）、`ACTIVE`、`PAUSED`、`ERROR`
  - 核对（2026-12-16）：`sync_tables` 的 CHECK 约束正好是这 4 个值。`INITIALIZING` 在 `create_sync` 和 `reset_sync` 的全量导入期间设置。远端当前只有 1 行 `ACTIVE`，其余 3 个值是靠代码和约束确认的，这次没有实测出现。
- [x] **C4 ERROR 恢复路径**：`resume_sync` 能重启 apply 并重试上一批；仍失败则 `reset_sync`
  - 已核对（只读代码，2026-12-16）：`resume_sync` 把 `PAUSED` 或 `ERROR` 改回 `ACTIVE` 并清空 `error_message`，不是这两种状态则报错；它不直接重启 apply，由 worker 下一轮接手。`reset_sync` 会重建复制槽、清空镜像、全量重灌，完成后回到 `ACTIVE`。
  - 已验证（本地 PG 16.15 + pg_lake 3.8，`test/runtime_verify_column_mapping.sql` 通过，退出码 0，结束后无残留同步表和复制槽）：
    - 测试绕过 DDL 钩子，直接把镜像列 `v` 改名。worker 下一轮 apply 失败，表进 `ERROR`，`error_message` 为 `lake_sync: column v is missing on mirror ...`。这一批的行一行都没写进镜像。
    - 表在 `ERROR` 时，`force_sync` 报 `table ... is in state ERROR; resume_sync first`。
    - 把列改回来，再执行 `resume_sync`，之后 `force_sync` 返回 `t`。heap 与 mirror 用 `EXCEPT ALL` 双向比对都是 0 行。apply 和 `last_sync_lsn` 在同一事务里提交，提交后才推进复制槽，所以失败的那一批会原样重试。
    - 暂停和恢复：暂停期间写入的 40 行不会进镜像；`resume_sync` 后追平，双向 0 行。
    - `reset_sync` 兜底：修复了探测表 er_t 的 15 行错误数据，之后双向 0 行。
  - 探测时发现 4 个问题，已修复（`src/pg_lake_sync.c`，不改表结构）：
    1. 镜像缺少某个非主键列时，apply 原来跳过这一列不报错，镜像里写成 NULL。er_t 探测里有 15 行的 `v` 因此变成了 NULL。现在改为报错，表进 `ERROR`。
    2. pgoutput（PG 16.15 的 `proto.c`）不发送生成列和已删列，apply 原来按位置把字段对应到全部 heap 列。表里有 STORED 生成列时，生成列后面的字段全部错一列，报 `invalid input syntax for type integer: "inc29"`。现在 apply 读取 Relation（`'R'`）消息，按列名对应；生成列在写镜像时按生成表达式计算。
    3. 在 `DROP` / `RENAME` / `ADD COLUMN` 之前解码的变更：
       - 按 Relation 消息里的列名匹配。
       - 改过名的列，如果列数和类型都一致就按位置匹配，否则报错并提示执行 `reset_sync`。
       - `ADD COLUMN ... DEFAULT` 之前的变更不带新列，原来写 NULL，现在用 heap 的 fast default（`attmissingval`）补上。实测过常量、日期、带引号的文本三种默认值，以及不带默认值的列。
    4. 生成列作为主键或复制标识的列时明确报错，因为逻辑解码不发送生成列。
  - 副作用：`pglake_test` 里的 `sync_pk` 在一个半成品构建运行期间进了 `ERROR`（`missing FROM-clause entry for table "d"`）。修复构建后执行 `resume_sync` 和 `force_sync`，结果为 1490 对 1490，双向 0 行，表回到 `ACTIVE`。这也正好验证了 C4 的恢复路径。
- [x] **C5 `create_sync` 的 5 个步骤**：建镜像、按需设置 REPLICA IDENTITY、锁 heap 全量导入、加入复制槽和 publication、状态迁到 ACTIVE
  - 原状（1.13 及以前）：没有设置 `REPLICA IDENTITY` 的步骤，导入时也不锁 heap，靠先建槽再导入衔接增量，导入和槽之间可能重叠。
  - 已对齐（1.14，`pg_lake_sync--1.13--1.14.sql`）：检查（TEMP、UNLOGGED、分区子表、`wal_level`）→ `lake_sync.ensure_replica_identity(heap)` 按需设置 REPLICA IDENTITY（NOTHING 且有主键设 DEFAULT，其余不足的情况设 FULL，分区树里的表一起设，并打印 `set REPLICA IDENTITY ... on table ...`）→ 建 publication、写 `INITIALIZING` → 建复制槽 → `LOCK TABLE ... IN SHARE MODE`，取 `pg_current_wal_insert_lsn()` 作为 `last_sync_lsn` → 建镜像并全量导入 → `ACTIVE` 并设置权限。`reset_sync` 同样在建槽后加锁取 LSN 再重灌。
  - 与文档的剩余差异：复制槽和 publication 在导入之前创建（文档写在导入之后），效果相同：导入以加锁时的 LSN 为界，之前的变更进导入，之后的进槽。
  - 验证（本地 PG 16.15 + pg_lake 3.8）：`test/runtime_verify_concurrent_create_sync.sql` 通过（退出码 0）。用两个 dblink 会话各循环 400 次写入（每次 COMMIT；有主键表含 INSERT / UPDATE / DELETE / 主键变更，无主键表含重复行、NULL、按 ctid 改删单份），同时对两张表执行 `create_sync`。`create_sync` 返回时两个写入会话都还在运行（`dblink_is_busy = 1`），说明导入确实与写入并发。之后 `force_sync` 返回 `t`，有主键表 1360 对 1360、无主键表 1750 对 1750，`EXCEPT ALL` 双向 0 行，两张表都是 `ACTIVE`。另有一次临时测试（未存文件）：2100 对 2100、2000 对 2000，同样 0 行差异。
  - 仍未对齐：镜像建表语句写死 `USING iceberg`，`mirror_storage = 'duckdb'` 只写进 `mirror_storage_type`，归到 G4 / 镜像存储一并处理。
- [x] **C6 无主键表**：有 UPDATE / DELETE 时是否自动处理 `REPLICA IDENTITY FULL`，还是报错或警告
  - 原状（1.13 及以前）：`create_sync` 在创建时就报 `table ... needs a primary key to be synced`，不会自动设 `REPLICA IDENTITY FULL`。apply 阶段遇到未变化的 TOAST 值才报错，并提示手动设 `REPLICA IDENTITY FULL`。
  - 已对齐（1.14）：去掉了必须有主键的检查，`create_sync` 自动设 `REPLICA IDENTITY FULL`。apply 端对无主键表按整行处理：每批按整行累计净份数（INSERT +1、DELETE −1、UPDATE 旧行 −1 新行 +1），落盘时用 NULL 安全的整行匹配读出镜像现有份数，删掉后按 `现有 + 净值` 重新插入；结果为负时打 WARNING 并按 0 处理。REPLICA IDENTITY FULL 下，新行里未变化的 TOAST 值从旧行补齐。键列改为跟随 replica identity（`relreplident = 'i'` 时用 identity 索引，否则用主键），`lake_sync.key_columns()` 同步修改。
  - 验证：`test/runtime_verify_nopk_replica_full.sql` 通过（退出码 0）。覆盖无主键表的重复行和 NULL、增量 INSERT / UPDATE / DELETE、同一批内插入又删除；含 TOAST 列的无主键表和未变化 TOAST 的 UPDATE（`big` 长度保持 12800）；有主键 + REPLICA IDENTITY FULL + TOAST，含主键变更和删除；无主键表 `reset_sync`。各场景 heap 与镜像 `EXCEPT ALL` 双向 0 行，状态都是 `ACTIVE`。
  - 未验证：同步建好后再去掉主键的情况；没有等值运算符的列类型只走了代码路径（`::text` 比较），没有专门构造用例。
- [x] **C7 T02~T04 输出**：`USING sync` 新建、`create_sync` 的 1 参和 2 参、`sync_tables` 的列和状态
  - 已核对（只读定义，2026-12-16）：`create_sync(heap, mirror_storage DEFAULT 'duckdb')`，所以 1 参和 2 参都可用；`sync_tables` 的列见 C2。
  - 实测（2026-12-16，`pls_d1`，起始 0|0|0，按 `test/doc_feature_check.sql` 的 T02~T04 执行）：
    - T02：`CREATE TABLE doc_orders (...) USING sync` 成功，`doc_orders` 为 `relkind = r`、`amname = heap`。语句返回时 `sync_tables` 里还没有这张表，镜像也还不存在：镜像由 worker 异步创建（pending create），约 2 秒后出现，状态 ACTIVE。紧接着的 `INSERT` 3 行正常，之后 `force_sync` 为 t，heap 3 对 mirror 3。
    - T03：1 参 `create_sync('doc_customers')` 成功；再用 2 参 `create_sync(..., 'duckdb')` 重复调用报 `mirror table public.doc_customers_duckdb_sync already exists`。2 参 `create_sync('doc_part2', 'iceberg')` 成功，`mirror_storage_type = iceberg`。
    - T04：3 张表都是 ACTIVE；`iceberg_table_oid` 与 `mirror_table_oid` 都指向 `<t>_duckdb_sync`；`mirror_storage_type` 分别为 duckdb / duckdb / iceberg；槽和发布为 `lake_sync_<oid>` / `lake_sync_pub_<oid>`（每表一个，见 G1）。
    - 三张表 `force_sync` 都是 t，`EXCEPT ALL` 双向 0 行（3/3、10/10、5/5）。`DROP TABLE` 后 sync_tables / 槽 / 发布 / 残留表均为 0。
  - 说明：`USING sync` 返回后，镜像要等 worker 下一轮才建好。需要立刻查镜像的脚本应先调 `force_sync`（T04 原脚本用的是 `pg_sleep(3)`）。日志里反复出现的 `pg_lake_iceberg: object store catalog export failed: ... object_store_catalog_location_prefix is not set` 是本地环境没配这个 GUC，与 pg_lake_sync 无关。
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
- [x] **C11 `pg_lake_engine.enable_duckdb_features = off`** 时，路由到 mirror 的查询退回普通 `Foreign Scan`
  - 已补（1.15，`src/pg_lake_sync.c`）：pg_lake_sync 定义了这个 GUC，默认 on，context postmaster。设成 off 并重启后，`_PG_init` 把 `pg_lake_table.enable_full_query_pushdown` 强制设为 off。路由到镜像的同步表和 `USING duckdb` 表都退回 `Foreign Scan`，行数正确。改回 on 并重启后，两者都回到 `Custom Scan (Query Pushdown)`，`postgresql.auto.conf` 恢复原样。
  - 验证：`test/runtime_verify_enable_duckdb_features.sql` 分三个阶段（`-v phase=setup|off|on`），阶段之间执行 `ALTER SYSTEM` 并重启。每个阶段都检查同步表和 `USING duckdb` 表的计划是否下推，并核对结果。2026-12-17 本地 PG 16.15 三个阶段都 PASS：off 时 `enable_full_query_pushdown` 被强制为 off，两张表都不下推，结果正确；`ALTER SYSTEM RESET` 并重启后恢复下推，`postgresql.auto.conf` 恢复原样。远端 PG 18.3（1.18，2026-12-17，经批准 `ALTER SYSTEM` 并重启两次）三个阶段也都 PASS，`postgresql.auto.conf` 恢复原样。下面两条是实现之前的记录。
  - **缺口（2026-12-16，不符合）：** 当前版本里没有这个 GUC。`SHOW` 报 `unrecognized configuration parameter`，SET 之后 `pg_settings` 里也查不到。`SET` 不报错，计划不变，仍是 `Custom Scan (Query Pushdown)`，所以这个开关目前没有任何效果。需要决定是补上这个 GUC，还是从文档里删掉。
  - 替代方案（2026-12-16，`pls_d1`，见 C14 实际效果）：文档描述的“退回普通 `Foreign Scan`”可以用现有的 `SET pg_lake_table.enable_full_query_pushdown = off` 得到。计划变为 `Foreign Scan`（`Relations: Aggregate on (<t>_duckdb_sync)`，`Engine: DuckDB`），结果与 heap 一致。文档可以改用这个 GUC；`enable_duckdb_features` 本身仍不存在，本项保持未勾选。
- [x] **C12 `routing_debug` 日志链路**（`client_min_messages = DEBUG1`）：
  - 核对（2026-12-16）：行为符合，措辞和清单里写的不同。
    - 索引列等值：`found sync table <oid>, routing to heap (index equality lookup)`。
    - 范围查询：`skipping index for non-equality operator`，然后 `mirror preferred: no indexed equality predicate`，最后 `routing <oid> to mirror table <oid> (query rewritten to use mirror table)`。
    - 非索引列等值：`mirror preferred: no indexed equality predicate`，然后 `routing ... to mirror table ...`。
    - 无 WHERE：`mirror preferred: no WHERE clause`，然后 `routing ... to mirror table ...`。
    - 聚合：`mirror preferred: aggregate/group/window/distinct query`，然后 `routing ... to mirror table ...`。
  - 差异（以上为 1.13 及以前）：没看到 `sequential scan preferred`，也没有 `iceberg table`、`underlying table` 的字样，实际写的是 `mirror`。
  - 已对齐（`src/router.c`）：日志级别为 DEBUG1，受 `routing_debug` 控制（off 时 0 条）。文档第 1082~1100 行的例子 `SELECT count(*) FROM sync_pk WHERE id > 100` 现在逐字输出：`found sync table ... (heap=..., iceberg=...)`、`skipping index for non-equality operator ">"`、`routing sync_pk to iceberg table sync_pk_duckdb_sync (sequential scan preferred)`、`query rewritten to use underlying table`。只改了日志措辞，路由决定不变：`id = 1` 仍是 `Index Scan`，`id > 1` 和聚合仍是 `Custom Scan (Query Pushdown)`，路由后结果与 heap 一致（1395 对 1395）。
  - 影响已有测试：`test/runtime_verify_b_items.sql` 的 B11 预期 `routing_debug` 不输出任何内容，现在会输出 DEBUG1，需要改预期（未改动该文件）。
  - `found sync table ...`
  - `skipping index for non-equality operator`
  - `routing ... to iceberg table ... (sequential scan preferred)`
  - `query rewritten to use underlying table`
- [x] **C13 持久化路由开关**：`ALTER DATABASE <库> SET lake_sync.auto_routing_enabled = on`，重新登录后 `SHOW` 为 on
  - 核对（2026-12-16，`pglake_test`）：通过。`ALTER DATABASE ... SET` 之后，新连接 `SHOW` 得到 `on`。之后只 `RESET` 这一项，新连接 `SHOW` 回到 `off`，库级配置恢复原样，`session_preload_libraries=pg_lake_sync` 和 `pg_lake_iceberg.default_location_prefix` 没有被动到。
  - 说明：`auto_routing_enabled` 默认是 `off`，路由默认不生效，文档里需要写明。本次只验证了 `SHOW` 的值，没有在这个新连接里再跑 EXPLAIN 看路由是否生效；路由效果由 C8~C10 的会话级 `SET` 验证。
- [x] **C14 文档里的 7 个 GUC 都存在，且默认值和 context 一致**：
  - 已补（1.15）：原来缺的 5 个现在由 pg_lake_sync 定义，并且都有实际效果（`src/pg_lake_sync.c`、`src/router.c`）：
    - `pg_lake_table.enable_heap_query_pushdown`（默认 on，user）：off 时同步表不再路由到镜像。
    - `pg_lake_table.enable_heap_filter_pushdown`（默认 on，user）：off 时带 WHERE 的查询留在 heap，不带 WHERE 的仍路由到镜像。
    - `pg_lake.enabled`（默认 on，sighup）：off 时既不路由，后台 worker 也不 apply；改回 on 后镜像追平。
    - `pg_lake_engine.duckdb_replication`（默认 on，sighup）：off 时后台 worker 不 apply，变更留在复制槽里；改回 on 后追平，状态 ACTIVE，spool 为 0。按代码，这个开关只拦后台 worker，`force_sync` 仍会 apply（没单独测）。
    - `pg_lake_engine.enable_duckdb_features`（默认 on，postmaster）：见 C11。
  - 验证：`test/runtime_verify_gucs.sql` 在新库上 exit 0。第 0 段确认 7 个 GUC 都存在，context 与文档一致；第 1~4 段覆盖上面前 4 个的效果，包括 `ALTER SYSTEM` 加 `pg_reload_conf()` 之后的情况。脚本结束时会重置它设过的 `ALTER SYSTEM` 项。
  - 风险：`pg_lake_table.*` 前缀已被 pg_lake_table 用 `MarkGUCPrefixReserved` 保留。保留只拦截未定义的占位参数，所以别的库仍能在这个前缀下定义参数，这是本项能实现的前提。如果以后的 pg_lake_table 版本自己定义了同名参数，两边会冲突，需要把定义改到 pg_lake_table 里。
  - 下面几条是实现之前的记录。
  - 已查存在性（2026-12-16，查 `pg_settings`）：7 个里只有 2 个存在。`pg_lake_table.enable_full_query_pushdown`（默认 on，context user）和 `lake_sync.routing_debug`（默认 off，context user）。
  - **缺口，当前库里不存在的 5 个：** `pg_lake_engine.enable_duckdb_features`、`pg_lake_engine.duckdb_replication`、`pg_lake.enabled`、`pg_lake_table.enable_heap_query_pushdown`、`pg_lake_table.enable_heap_filter_pushdown`。
  - 已核对默认值和 context（2026-12-16，`pls_d1` 的 `pg_settings`）：存在的 2 个与文档第 77、81 行一致。`lake_sync.routing_debug` 默认 off，context user；`pg_lake_table.enable_full_query_pushdown` 默认 on，context user。
  - 文档示例里用到但不在 GUC 表里的 `lake_sync.auto_routing_enabled`：存在，默认 off，context user，所以文档里的 `SET`、`ALTER DATABASE … SET`、`RESET` 写法都可用。
  - 实际效果（2026-12-16，`pls_d1`，表 `g14_t` 5000 行，`grp = g % 7`，已 `create_sync` 并 `force_sync` 返回 t）：
    - `auto_routing_enabled = on`，`enable_full_query_pushdown` 默认 on：`SELECT grp, count(*), sum(v) … GROUP BY grp ORDER BY grp` 的计划是 `Custom Scan (Query Pushdown)`，`Engine: DuckDB`，整条查询（ORDER_BY / HASH_GROUP_BY / READ_PARQUET）下推。
    - 同一会话再 `SET pg_lake_table.enable_full_query_pushdown = off`：计划变为 `Foreign Scan`，`Relations: Aggregate on (g14_t_duckdb_sync)`，`Engine: DuckDB`。仍然路由到镜像，聚合仍在 DuckDB 执行，只是不再走整查询下推，改走 FDW 的聚合下推。
    - 两种计划的结果与关闭路由时直接读 heap 的结果完全一致（7 组，例如 `0|714|2680177.5`、`1|715|2681250`）。
    - `ALTER DATABASE pls_d1 SET lake_sync.auto_routing_enabled = on` 后，新会话 `SHOW` 为 `on`，`SELECT count(*) FROM g14_t` 的计划是 `Custom Scan (Query Pushdown)`；`ALTER DATABASE … RESET` 后新会话恢复为 `off`。
    - 清理：`DROP TABLE g14_t` 后 sync_tables / 复制槽 / 发布均为 0|0|0。
  - 结论：存在的 GUC 行为与文档一致；文档 GUC 表中另外 5 个（`pg_lake_engine.enable_duckdb_features`、`pg_lake_engine.duckdb_replication`、`pg_lake.enabled`、`pg_lake_table.enable_heap_query_pushdown`、`pg_lake_table.enable_heap_filter_pushdown`）仍不存在，所以本项保持未勾选。另：文档把 "Foreign Scan" 回退归因于 `enable_duckdb_features`，实际可由 `enable_full_query_pushdown = off` 得到（见 C11）。
  - 清单外还有 5 个 `lake_sync.*` GUC：`auto_routing_enabled`（默认 off，user）、`batch_size`（10000，sighup）、`max_lag_seconds`（30，user）、`poll_interval_ms`（1000，sighup）、`route_cache_ttl_ms`（1000，user）。文档里是否提到，没核对。

原清单项：`pg_lake_engine.enable_duckdb_features`、`pg_lake_engine.duckdb_replication`、`pg_lake.enabled`、`pg_lake_table.enable_full_query_pushdown`、`pg_lake_table.enable_heap_query_pushdown`、`pg_lake_table.enable_heap_filter_pushdown`、`lake_sync.routing_debug`（T01 查过缺失的 GUC，结果没逐条看）
- [x] **C15 `wal_level` 不是 logical 时**：`force_sync` 是报错还是挂住（文档前后说法不一致，先以实测为准）
  - 已验证（独立的临时集群 PG 16.15，端口 55433，库 `c15`，2026-12-16）。结论：**报错，不会挂住**。文档第 14 行「将报错」与实测一致；第 1275 行「force_sync 会挂住」与实测不符。
  - 情况 A：`wal_level = replica` 时调用 `create_sync`，报 `wal_level must be logical (restart required)`。不留任何残留：`sync_tables`、复制槽、publication、镜像表均为 0。对这张未同步的表调用 `force_sync`，立即报 `table c15_t is not synced`；`get_sync_lag` 返回 NULL。
  - 情况 B：同步表已建好（ACTIVE，复制槽存在）后把 `wal_level` 改为 `replica` 并重启，PostgreSQL 16 本身拒绝启动：`FATAL: logical replication slot "lake_sync_<oid>" exists, but wal_level < logical`。这是 PG 的行为，lake_sync 无法绕过。文档没有提到这一点，运维上需要注意：降级 `wal_level` 之前必须先 `drop_sync` 或删掉复制槽。
  - 情况 C：先删除复制槽，再降到 `replica` 重启。worker 在第一轮就把表标记为 ERROR，`error_message = 'logical decoding requires wal_level >= logical'`；之后 `force_sync` 立即报 `table c15_t is in state ERROR; resume_sync first`（耗时 0 s，30 s 的 `statement_timeout` 未触发），`get_sync_lag` 继续增长。
  - 恢复：把 `wal_level` 改回 `logical` 并重启。复制槽已丢失时，`resume_sync` 之后 worker 再次进入 ERROR（`replication slot "lake_sync_<oid>" does not exist`）；`reset_sync` 会重建复制槽并全量重导，之后 `force_sync` 返回 `t`，heap 26 对 mirror 26，`EXCEPT ALL` 双向 0 行，状态为 ACTIVE。
  - 顺带修复（`src/pg_lake_sync.c` 主 worker 循环）：apply 失败时 worker 会打印 `WARNING: you don't own a lock of type ExclusiveLock`。原因是 `PG_CATCH(2)` 里的 `continue` 只跳出 `PG_TRY` 宏自身的 `do { } while (0)`，没有跳出 `foreach`，于是落到 `PG_END_TRY` 之后的无条件释放，表锁被释放两次（临时调试日志显示：第一次 `held=1`，第二次 `held=0` 时打印警告）。改为用 `released` 标志控制，只释放一次。不影响数据（`mark_table_error` 已先执行），但会让日志误报。复现方法：表为 ACTIVE 时删除其复制槽。修复后同样复现，警告为 0，worker 不残留 advisory 锁，`reset_sync` 后 heap 27 对 mirror 27，双向 0 行。其他 `PG_CATCH` 块已检查，没有同类写法。
- [x] **C16 `force_sync` 阻塞等待追到当前 LSN**，worker 不在时的行为
  - 已验证（本地 PG 16.15，`pls_d1`，2026-12-16）：先用 `pg_terminate_backend` 停掉同步 worker（`application_name = 'pg_lake_sync worker'`，确认数量为 0），再插入 200 行、更新 10 行，随即调用 `force_sync`。返回 `t`，耗时 74 ms，heap 300 对 mirror 300，`EXCEPT ALL` 双向 0 行。
  - 原因：`force_sync` 不依赖常驻 worker。它在自己的 task worker 里执行 `force_sync_proc`：以调用时的 `pg_current_wal_insert_lsn()` 为目标，循环 apply、提交、推进复制槽，直到追平才返回。所以它是阻塞的，效果和文档一致；实现上不是「通知 worker 刷新」，而是自己 apply。
  - worker 恢复：pg_extension_base 在几秒内重新拉起同步 worker（新 pid，新的 `backend_start`），之后插入的一行被新 worker 应用到镜像。
  - 未验证：`max_worker_processes` 被占满、task worker 起不来时 `force_sync` 的表现。
- [x] **C17 `get_sync_lag(oid)` 返回 interval**，且能同时查多张表
  - 已验证（本地 PG 16.15，`pls_d1`，2026-12-16）：在临时表 `orders`、`customers` 上原样执行文档示例，一条语句返回两列 interval（`00:00:00.065703`、`00:00:00.007358`）。`pg_typeof` 为 `interval`；未同步的表返回 NULL。
- [x] **C18 扩展安装和卸载**：`CREATE EXTENSION pg_lake CASCADE` 依次装上依赖；`lake.version()` 可用；`DROP EXTENSION pg_lake_engine CASCADE` 级联卸载其余扩展
  - 已验证（临时集群 PG 16.15，端口 55433，新库 `c18`，2026-12-16）：
    - `CREATE EXTENSION pg_lake CASCADE`：NOTICE 顺序与文档一致（pg_lake_table、pg_lake_engine、pg_extension_base、pg_map、pg_lake_iceberg、btree_gist、pg_lake_copy），**但没有安装 `pg_lake_sync`**，文档输出的最后一行 `installing required extension "pg_lake_sync"` 不出现。原因：`pg_lake.control` 的 `requires` 不含 pg_lake_sync。pg_lake 扩展不在本仓库内，需要另行 `CREATE EXTENSION pg_lake_sync CASCADE`。
    - 版本号：所有 pg_lake 扩展都是 3.8，pg_lake_sync 是 1.14。文档示例里的 3.2～3.5 是旧版本号。
    - `lake.version()` 存在，但在本地构建上返回 ` ()`（构建时没有写入分支和提交号）。文档示例是 `main (2d50ce2)`。
    - `DROP EXTENSION pg_lake_engine CASCADE`：级联删除 6 个对象（pg_lake_iceberg、pg_lake_table、镜像外表、pg_lake_sync、pg_lake_copy、pg_lake），文档写的是 5 个。heap 表保留，仍可写入；该库的 worker 都退出。重新 `CREATE EXTENSION` 后可以正常使用。
    - **缺陷（已修复，`src/ddl_hook.c`）：卸载后留下复制槽 `lake_sync_<oid>` 和 publication `lake_sync_pub_<oid>`。** 复制槽不再推进，会一直占住 WAL；在它被删除之前，`wal_level` 也降不下来（见 C15 情况 B）。原因：级联删除把 pg_lake_sync 的 `sql_drop` 事件触发器和 `lake_sync.*` 函数一起删掉了，没有任何代码再去删复制槽和 publication。
    - 修复：ProcessUtility 钩子在 `DROP EXTENSION`、`DROP SCHEMA`、`DROP OWNED` 执行前记下 `sync_tables` 里的复制槽和 publication；执行后若 pg_lake_sync 已不存在，立即删除 publication（事务性），复制槽在 pre-commit 时删除（非事务性），所以 `ROLLBACK` 和 `ROLLBACK TO SAVEPOINT` 都会保留两者。复制槽仍被占用时最多等 5 s，之后打 WARNING 而不阻塞；`PREPARE TRANSACTION` 会被拒绝。
    - 修复后验证（库 `c18`）：`BEGIN; DROP EXTENSION pg_lake_engine CASCADE; ROLLBACK` 后 1 个复制槽、1 个 publication、扩展仍在，继续同步 21/21；`SAVEPOINT` + `DROP EXTENSION pg_lake_sync` + `ROLLBACK TO SAVEPOINT` + `COMMIT` 后同样保留，22/22；直接 `DROP EXTENSION pg_lake_engine CASCADE` 后 0 个复制槽、0 个 publication；重新安装后可再次 `create_sync`，22/22；单独 `DROP EXTENSION pg_lake_sync` 后也是 0/0，但镜像外表 `<t>_duckdb_sync` 保留（不属于扩展成员，需要手动删除）。日志无新的 ERROR/WARNING。
    - 回归测试：`test/runtime_verify_drop_extension.sql`（会删除并重装 pg_lake 系列扩展，只能在临时库运行），覆盖 ROLLBACK、ROLLBACK TO SAVEPOINT、级联卸载、重装后再同步、单独卸载 pg_lake_sync。在 `c18` 上连续运行两次，均 exit 0、PASS，运行后 0 个复制槽、0 个 publication，日志无新的 ERROR/WARNING。
    - 另测 `DROP SCHEMA lake_sync CASCADE`（有 1 张同步表）：卸载后 0 个复制槽、0 个 publication，重新 `CREATE EXTENSION pg_lake_sync` 正常。`DROP OWNED` 和复制槽被占用 5 s 后打 WARNING 的分支已于 2026-12-17 补测，过程中修了两个问题，见 C26、C27。
    - 已补（1.15，`src/ddl_hook.c`）：`CREATE EXTENSION pg_lake CASCADE` 执行成功后，如果 pg_lake_sync 还没装，钩子在同一个事务里执行 `CREATE EXTENSION IF NOT EXISTS pg_lake_sync`，并打印 `NOTICE:  installing required extension "pg_lake_sync"`，与文档输出的最后一行一致。只在带 CASCADE 时这样做；pg_dump 恢复时逐个建扩展、不带 CASCADE，不受影响。
    - 验证：`test/runtime_verify_create_extension_cascade.sql` 在空库上 exit 0。覆盖：
      - ROLLBACK 后不留下任何扩展；
      - 装上的扩展集合正确，pg_lake_sync 是默认版本；
      - 装完立刻能用 `USING sync` 和 `force_sync`；
      - `DROP EXTENSION pg_lake_engine CASCADE` 把 pg_lake_sync 一起删掉，剩 0 个复制槽、0 个 publication；
      - 不带 CASCADE 时不装 pg_lake_sync；
      - pg_lake_sync 已经装了时不重复装。
    - 级联对象数：带一张同步表时是 6 个，比文档多的那个是该表的镜像外表。没有同步表时应为 5 个，与文档一致。这是推算，没有单独看那种情况下的 NOTICE。
    - C18 已勾选（2026-12-17）：远端 PG 18.3 上的 pg_lake 是从 git 检出（`/opt/pg_lake`，提交 a573f203）构建的，`lake.version()` 返回 `main (a573f203)`，格式与文档里的 `main (2d50ce2)` 一致，只是提交号不同。本地返回 ` ()`，是因为 `/tmp/pglake_build` 不是 git 检出，pg_lake 的 Makefile 用 `git describe` / `git rev-parse` 都取不到值。这是本地构建环境的问题，不是产品差距。README 第 16 条记了这一点。
- [x] **C19 文档里的全库监控 SQL 能原样执行**：列存表清单、全库表类型汇总、延迟超过 60 秒、非 ACTIVE 状态、复制槽占用
  - 已验证（本地 PG 16.15，`pls_d1`，2026-12-16）：heap/镜像名对照、列存表清单、表类型汇总、延迟超过 60 秒、非 ACTIVE、复制槽占用 6 条 SQL 原样执行都成功。对照表 `mirror_storage_type = duckdb`、`ACTIVE`；延迟和非 ACTIVE 两条为空集；列存表清单为空（没有 `USING duckdb`，见 G4）。
  - 文档 SQL 本身的问题（不是代码问题）：表类型汇总只排除了 `lake_sync`、`lake_engine`，所以 pg_lake 自己的 `extension_base`、`lake_iceberg`、`lake_table` 目录表和 `pg_temp_*` 也会作为 `plain heap` 列出；文档的示例输出里只有 `public`。
  - Q1 排查 SQL：`backend_type = 'background worker'` 统计为 0，但同步 worker 正在运行。pg_extension_base 起的 worker 的 `backend_type` 是 `pg base extension worker`（同步 worker 的 `application_name` 为 `pg_lake_sync worker`），所以按文档的写法查不到。要查同步 worker 是否在运行，用 `application_name = 'pg_lake_sync worker'`。
    - 远端 PG 18.3 复核（2026-12-17，只读，库 `pglake_test`）：同步 worker 那一行是 `pg base extension worker | pg_lake_sync worker`；`backend_type = 'background worker'` 计数为 0，`application_name = 'pg_lake_sync worker'` 计数为 1。规格文件是用户的，这里不改；正确查法写在 README 第 18 条。

- [x] **C20 路由：heap 在 `create_sync` 之前删过列**（整套回归时发现的崩溃，已修复）
  - 现象（2026-12-17，本地 PG 16.15）：`test/runtime_verify_b_items.sql` 的 B4 让后端进程 signal 11 崩溃，服务器随之进入崩溃恢复，后面的脚本全部连不上。崩溃栈：`lake_sync_planner` → `LakeTablePlanner` → `standard_planner` → `build_base_rel_tlists` → `add_vars_to_targetlist` → `bms_add_members`（地址 `0x1c0`）。
  - 原因（`src/router.c`）：路由只把 RTE 的 `relid` 换成镜像，Var 的列号仍是 heap 的。heap 删过列时，镜像建表时不带这一列，两边列号不同（B4：heap `id=1 a=3 b=4`，镜像 `id=1 a=2 b=3`）。`b` 的列号 4 超出镜像的列数，planner 越界访问。列号没越界时则可能读错列。
  - 修复：换表之前按列名把 heap 列号映射到镜像列号（`map_variable_attnos`），同时改写 `RTEPermissionInfo.selectedCols` 和 RTE 的 `eref` 列名。两边列号一致时（通常情况）不做任何改动。下面几种情况不路由，留在 heap：heap 的某个列在镜像上找不到同名列；整行引用（`SELECT t FROM t`）；带列别名（`FROM t AS q(i, aa, bb)`）；显式 `JOIN ... ON`（join RTE 里还记着输入列号）。
  - 验证：在新库上手工复现 B4，不再崩溃。`SELECT *`、单列、聚合、相关子查询、逗号写法的自连接都路由到镜像（`Custom Scan (Query Pushdown)`），结果与关闭路由时读 heap 完全一致。整行引用和显式 JOIN 留在 heap，`routing_debug` 给出原因。回归测试：`test/runtime_verify_routing_dropped_column.sql`，还覆盖删列之后的增量 UPDATE / DELETE。
  - 说明：第一次整套回归在崩溃之后的结果（b_items 之后的脚本、doc 脚本、卸载、级联安装、升级）都是无效的，修复后重跑。

- [x] **C21 路由：`char(n)` 列的查询结果错误**（整套回归时发现，已修复）
  - 现象（2026-12-17，本地 PG 16.15）：同步表 `sh_c (id, c char(3))`，三行 `'xy'`、`'abc'`、`'q'`。路由到镜像后 `WHERE c = 'xy'` 返回 0 行，`WHERE c IN ('xy', 'q')` 没有返回任何行；关闭路由读 heap 分别是 1 行和 `1,3`。原因同 G4 差异 4：镜像里的值带尾部空格，DuckDB 按 VARCHAR 比较。
  - 修复（`src/router.c`，`query_uses_unroutable_column`，最初叫 `query_uses_bpchar_column`，后来并入 C24 的列类型检查）：按 `RTEPermissionInfo.selectedCols` 判断查询是否引用了同步表的 char(n) 列，包括 char(n) 上的 domain、char(n)[]、`SELECT *` 和整行引用。引用了就留在 heap，`routing_debug` 给出原因。只用其他列的查询（`count(*)`、按非 char 列过滤或分组）照常路由。
  - 验证：`test/runtime_verify_routing_bpchar.sql` 在新库上 exit 0，全部为 t。覆盖哪些查询留在 heap、哪些路由；等值、`IN`、`<`、domain 和其他列过滤在路由开和关时结果一致；增量 UPDATE、DELETE、INSERT 加 `force_sync` 之后结果仍然一致。
  - 代价：带 char(n) 列的同步表，凡是用到这一列的查询都不再加速。要加速需要把列改成 `varchar(n)` 或 `text`。

- [x] **C22 增量同步：带类型修饰符的列被截断**（用户的 `test/runtime_verify_b_items.sql` B1 发现，已修复）
  - 现象（2026-12-17，本地 PG 16.15）：同步表的 `char(5)` 主键，增量 INSERT 的 `'fghij'` 在镜像里变成 `'f'`。之后按这个键 DELETE 时镜像找不到行，heap 3 行，镜像 4 行。全量导入不受影响。
  - 原因（`src/pg_lake_sync.c`）：增量 apply 生成的类型转换用 `format_type_be(atttypid)`，丢掉了 `atttypmod`。`::character` 就是 `char(1)`，`varchar(n)`、`numeric(p,s)`、`timestamp(p)` 的声明也一样会丢。
  - 修复：`load_relinfo` 多读一列 `atttypmod`（`RelInfo.attTypmods`）。生成列表达式、`append_unnest_select`、`append_row_values` 这三处转换都改用 `format_type_with_typemod`，代码里不再使用 `format_type_be`。
  - 验证：`test/runtime_verify_typmod_incremental.sql` 在新库上 exit 0，6 行检查都是 t。表里有 `char(5)` 主键、`varchar(3)`、`numeric(6,2)`、`timestamp(0)`、`char(3)[]` 和 `char(4)` 生成列。脚本覆盖全量导入、增量 INSERT 和 UPDATE、按 char 键 DELETE，以及修改主键的 UPDATE。每一步都用双向 `EXCEPT ALL` 比较 heap 和镜像的文本形式与 `octet_length`。

- [x] **C23 路由：非 C 排序规则下文本排序和范围比较结果错误**（用户的 b_items B2 发现，已修复）
  - 现象（2026-12-17，本地 PG 16.15，数据库排序规则 `zh_CN.UTF-8`）：五行 `t = 'a','B','_x','Z','b'`。
    - `ORDER BY t`：路由后是 `2,4,3,1,5`，heap 是 `3,1,5,2,4`。路由结果就是 heap 上 `COLLATE "C"` 的顺序。
    - `t < 'b'`：路由后是 `1,2,3,4`，heap 是 `1,3`。
    - `min(t)/max(t)`：路由后是 `B/b`，heap 是 `_x/Z`。
  - 原因：DuckDB 按字节比较和排序文本，不看 PostgreSQL 的排序规则。
  - 修复（`src/router.c`，`collation_sensitive_walker`）：每次 planner 调用对整条语句检查一次，包括子查询、CTE 和 SubLink，只有在有表要路由时才做。以下两种情况整条语句留在 heap，`routing_debug` 给出原因：
    - 用非 C 排序规则做依赖顺序的操作：`<`、`<=`、`>`、`>=`（包括 BETWEEN 和 `= ANY` 以外的数组比较）、ORDER BY、窗口 ORDER BY、`min`/`max`、聚合内的 ORDER BY、GREATEST/LEAST、行比较、`ILIKE`、`~*`；
    - 用到非确定性排序规则，等值比较也算。

    等值、`IN`、`<>`、GROUP BY 和带 `COLLATE "C"` 的排序或比较照常路由。必须检查整条语句，因为外层 ORDER BY 会和被路由的子查询一起下推。
  - 验证：`test/runtime_verify_routing_collation_numeric.sql` 在新库上 exit 0。29 条查询的路由决策都符合预期，路由开和关的结果一致；增量 UPDATE、DELETE、INSERT 之后再比较一遍，结果相同。
  - 代价：非 C 排序规则的库里，按文本排序或做范围过滤的查询不再加速。写 `COLLATE "C"` 可以继续加速，结果按字节序。
  - 排序规则为 C 的库（2026-12-17）：用 `CREATE DATABASE ... TEMPLATE template0 LOCALE 'C' ENCODING 'UTF8'` 建库（`datcollate = C`，provider `c`）。同一测试在本地 PG 16.15 和远端 PG 18.3 上都 exit 0，结果一致；远端走的是 PG 18 的 `collate_is_c` 分支。测试在这种库里不检查路由决策，只比较结果。

- [x] **C24 路由：镜像上类型不同的列（numeric 转成 double）**（用户的 b_items B6 发现，已修复）
  - 现象（2026-12-17，本地 PG 16.15）：pg_lake 把不带精度的 `numeric` 和精度大的 `numeric(40,10)` 存成 double precision。路由后返回的是舍入值（`1.1234567890123457`、`123456789012345680000000000000`），heap 是原值。`numeric(10,2)` 在镜像上仍是 `numeric(10,2)`。哪个精度开始转成 double 由 pg_lake 决定，未核实阈值。
  - 修复（`src/router.c`，`query_uses_unroutable_column`）：按列名比较 heap 和镜像同名列的基础类型。类型不同，且两个方向都不能二进制转换时（`varchar` 和 `text` 可以，`numeric` 和 `double` 不行），引用了这一列（包括 `SELECT *` 和整行引用）的查询留在 heap。
  - 验证：同 C23 的测试，覆盖不带精度的 `numeric`、`sum(n)`、`numeric(40,10)` 和 `SELECT *`；`numeric(10,2)` 照常路由，结果一致。
  - 代价：引用这类列的查询不再加速。要加速，需要用镜像上能保留的 `numeric(p,s)`。

- [x] **C25 PG 18：无主键表带 STORED 生成列，同步后 UPDATE / DELETE 报错**（远端 PG 18.3 跑 `runtime_verify_column_mapping.sql` 时发现，1.16 修复）
  - 现象（2026-12-17，远端 PG 18.3）：`cmv_gnp (a int, g int GENERATED ALWAYS AS (a * 3) STORED, b text)` 没有主键，`create_sync` 设了 REPLICA IDENTITY FULL。之后 heap 上的 UPDATE 报 `cannot update table "cmv_gnp"`，DETAIL `Replica identity must not contain unpublished generated columns.`。PG 16 不受影响。
  - 原因：PG 18 的发布有 `pubgencols`，默认 `'n'`（不发布生成列）。FULL 标识包含所有列，其中有未发布的生成列，PG 18 就拒绝 UPDATE 和 DELETE。影响的是用户自己的写入，不只是同步。
  - 修复（`pg_lake_sync--1.15--1.16.sql`，`src/pg_lake_sync.c`）：
    - 新函数 `lake_sync.publication_publish_gencols(pub)`：PG 18 及以上、`pubgencols <> 's'` 时执行 `ALTER PUBLICATION ... SET (publish_generated_columns = stored)`；没有权限时 WARNING 并保留原样。
    - `pool_prepare` 在 PG 18 及以上建共享发布时带 `publish_generated_columns = stored`，已有的共享发布缺这个选项时补上。
    - 升级脚本对 `slot_pool` 和 `sync_tables` 里记录的所有发布（共享的和 1.15 以前的单表发布）补上这个选项。
    - apply：`read_relation` 按列名识别收到的生成列并忽略，改名回退的按位置匹配跳过它们；没有 Relation 消息时，`read_row` 按列数判断变更里是否带生成列。生成列的值仍按 heap 的表达式计算。
  - 验证：
    - 本地 PG 16.15：全新安装为 1.16；column_mapping exit 0；1.15 → 1.16 升级带有主键表和无主键生成列表，升级后增量 INSERT/UPDATE/DELETE 加 `force_sync`，双向 `EXCEPT ALL` 都是 0/0。
    - 远端 PG 18.3：全新安装 1.16，共享发布 `pubgencols = s`，column_mapping exit 0（上次 exit 3）。在 1.15 上先复现 UPDATE 报错，升级到 1.16 后 `pubgencols` 由 `n` 变为 `s`，UPDATE、DELETE 成功，两张表 0/0，均为 ACTIVE。
    - 远端 `pglake_test` 1.15 → 1.16：旧单表发布 `lake_sync_pub_26647` 的 `pubgencols` 变为 `s`，`demo` 100000/100000，0/0，`force_sync` 返回 true。
    - 远端 PG 18.3，改名回退：有主键表 `rg_pk` 和无主键表 `rg_np` 都带 STORED 生成列。`pause_sync` 后写入 INSERT/UPDATE/DELETE，再 `RENAME COLUMN b TO c`，改名后继续写，然后 `resume_sync` 加 `force_sync`。回放的是改名前的 Relation 消息（带生成列），走改名回退的按位置匹配。两张表双向 `EXCEPT ALL` 都是 0/0，均为 ACTIVE，无崩溃（临时库）。
    - 回归脚本 `test/runtime_verify_gencols_upgrade.sql`（在没有装 pg_lake_sync 的临时库运行）：先装 1.15，在 PG 18 上确认 UPDATE 报错；升级到 1.16 后确认 `pubgencols` 由 `n` 变为 `s`，并检查升级前积压的变更和升级后的增量；删掉共享发布的选项后再 `create_sync`，确认选项补回；最后覆盖改名前变更的回放。本地 PG 16.15 跳过 PG 18 专属检查后 PASS；远端 PG 18.3 所有检查都执行，PASS。
    - 整套回归：本地 PG 16.15 26 个脚本 exit 0；远端 PG 18.3 第 1 组 15 个脚本 exit 0（`gucs` 改服务器级设置，远端跳过；1.18 上已补跑，见「1.18 验证」）。
  - 非属主 WARNING 分支（2026-12-17）：`runtime_verify_gencols_upgrade.sql` 第 5 段只在 PG 18 及以上运行。它用 NOLOGIN 角色 `gu_not_owner` 对别人的发布 `gu_other_pub` 调用 `publication_publish_gencols`。远端 PG 18.3 输出 `WARNING: lake_sync: cannot set publish_generated_columns on publication gu_other_pub: must be owner of publication gu_other_pub` 和 HINT，`pubgencols` 仍是 `n`，PASS。本地 PG 16 跳过这一段。升级本身走不到这个分支：`ALTER EXTENSION ... UPDATE` 需要超级用户，而超级用户不受发布属主的限制。只有非超级用户调用 `create_sync` / `pool_prepare`，或直接调用这个函数时，才会出现这个 WARNING。

- [x] **C26 调用角色是 NOLOGIN 时 task worker 起不来**（补 `DROP OWNED` 测试时发现，已修复）
  - 现象（2026-12-17，本地 PG 16.15）：扩展属主是 NOLOGIN 角色 `do_owner`。以这个角色执行 `create_sync`，报 `lake_sync task finished without a result (worker crashed?)`，服务器日志里是 `FATAL: role "do_owner" is not permitted to log in`。
  - 原因：task worker（create、reset、force）用 `BackgroundWorkerInitializeConnectionByOid` 以调用角色登录，然后经 libpq 连回本库。NOLOGIN 角色这两步都通不过。
  - 修复（`src/task.c`）：`TaskPayload` 增加 `loginid`。调用角色能登录时，行为不变。不能登录时，worker 改用会话用户登录；会话用户也不能登录时，用认证用户。连上之后单独执行一次 `SET ROLE <调用角色>`，任务仍以调用角色运行。所有调用点（`pg_lake_sync_run_task`，以及 `ddl_hook.c` 里排队执行的 create / reset）都在事务里，可以查系统缓存。pg_hba 的要求现在针对登录角色。
  - pg_lake 的限制（本仓库改不了）：PG 17 以前，`pg_extension_base/src/attached_worker.c` 拒绝以 NOLOGIN 角色启动 attached worker（`failed to start a background worker as role %s because it has NOLOGIN`），而镜像写入走的是 `extension_base.run_attached`。所以在 PG 16 上，当前角色是 NOLOGIN 时仍然写不了镜像。测试在 PG 17 以前改用 LOGIN 属主。
  - 验证：本地 PG 16.15 上 `test/runtime_verify_drop_owned.sql`（LOGIN 属主）PASS：`BEGIN; DROP OWNED BY do_owner; ROLLBACK` 后扩展、槽和发布都保留，同步照常（0/0）；提交后扩展、槽和发布全部删除。PG 18 上的 NOLOGIN 路径还没验证，需要先在远端装新的 .so 并重启。

- [x] **C27 卸载时被占用的共享槽要等两轮**（补槽被占用的测试时发现，已修复）
  - 现象（2026-12-17，本地 PG 16.15）：`pg_recvlogical` 占住共享槽时执行 `DROP EXTENSION pg_lake_sync`，等了 10 秒，同一个槽的 WARNING 出现了两次。
  - 原因：池成员在 `sync_tables.replication_slot_name` / `publication_name` 里记的就是共享槽和共享发布。`collect_sync_objects` 读完 `sync_tables` 又读一遍 `slot_pool`，同一个名字被登记两次。发布的第二次删除被 `DROP PUBLICATION IF EXISTS` 吞掉了，所以只有槽表现出问题。
  - 修复（`src/ddl_hook.c`）：新增 `append_unique_name`，每个槽名和发布名只登记一次。
  - 验证：`test/runtime_verify_slot_busy_drop.sql` 先持有池锁，让 worker 不碰共享槽，再用 `pg_recvlogical --no-loop` 占住共享槽，然后执行 `DROP EXTENSION pg_lake_sync`。检查四点：等待时间在 4.5～8 秒之间，发布已删，槽保留且仍是 active，停掉 `pg_recvlogical` 后能手工删掉槽、本库不剩任何槽。修复后在本地 PG 16.15 上等了 5 秒，WARNING 和 HINT 各出现一次，PASS；`runtime_verify_drop_owned.sql` 重跑也 PASS。远端还没跑：需要先装新的 .so 并重启。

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
- [x] 新装：`CREATE EXTENSION pg_lake CASCADE` 后再 `CREATE EXTENSION pg_lake_sync`，版本为 1.14，`ensure_replica_identity` 存在（本地 `pls_fresh` 库）。注意：1.14 时 `pg_lake CASCADE` 不会带上 `pg_lake_sync`；1.15 起会带上，见 C18。
- [x] 升级：1.12 → 1.14 带一张已同步表（`pls_upgrade`），升级后增量 UPDATE + `force_sync`，`EXCEPT ALL` 双向 0 行；1.13 → 1.14（`pglake_test`），`key_columns('sync_pk') = {id}`，`pg_catalog.sync_status` 可用。
- [x] 1.13 `force_sync` 达到 `max_rounds` 时报错 `force_sync stopped after % rounds ...`（HINT 提示加大 `max_rounds`），`max_rounds < 1` 报 `max_rounds must be greater than zero`，对未同步的表报 `table ... is not synced` 且不残留锁。影响已有测试：`runtime_verify_b9_b5.sql`、`runtime_verify_b9_small_batch.sql`、`runtime_verify_b_items.sql`（约第 222 行）预期达到上限时返回 `t`，现在会报错（未改动这些文件）。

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
- `demo` 的复制槽 `lake_sync_26647` 曾显示 `active = f`。2026-12-17 远端重启并升级到 1.16 后为 `active = t`，`active_pid` 是同步 worker（`backend_type = pg base extension worker`，`application_name = pg_lake_sync worker`）。worker 每轮读完槽就释放，所以两轮之间看到 `f` 是正常的。2026-12-17 经批准执行 `reset_sync('demo')`：`demo` 迁到共享槽 `sync_pool_slot_16452_0` / `sync_pool_pub_16452_0`（`pubgencols = s`），旧槽 `lake_sync_26647` 和旧发布已删除，`slot_pool` 有一行，`change_spool` 为空；之后 ACTIVE，`force_sync` 返回 true，100000/100000，双向 `EXCEPT ALL` 0/0，服务器日志无新的 ERROR 或崩溃。
- 段首页长页头（`page offset 40`）分支还没有真正跑到。
- 1.13–1.16 的改动在分支 `pg_lake_sync-1.16-duckdb-doc-alignment`（提交 77cf8ee），C26、C27 的修复和补测脚本在 c7f71a3，都已推送到 GitHub，PR 是 https://github.com/boaom/pg_lake/pull/1。
