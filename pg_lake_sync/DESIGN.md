# pg_lake_sync 设计(基于 Snowflake-Labs/pg_lake)

目标:复刻云厂商 DuckDB 加速的 `lake_sync` 能力,作为 pg_lake 之上的新扩展。

## 1. 现状盘点(已核对 pg_lake 源码)

| 能力 | pg_lake 是否已有 | 位置 |
|---|---|---|
| DuckDB 执行引擎 | 有 | pgduck_server(独立进程,端口 5332) |
| 列存表 | 有,`CREATE TABLE ... USING iceberg` | pg_lake_table/src/ddl |
| 查询下推 | 有 | `pg_lake_table.enable_full_query_pushdown`,planner/query_pushdown.c(CustomScan "Query Pushdown") |
| 后台 worker 框架 | 有 | pg_extension_base: RegisterBaseWorker |
| 官方同步方案 | 仅 pg_incremental+pg_cron 按序列号拉取 | docs/use-case-iceberg-sync.md,不覆盖 UPDATE/DELETE |
| 逻辑复制式同步表 | **无** | 需新写 |
| 自动路由 | **无** | 需新写 |
| sync_status 视图 | **无** | 需新写 |

## 2. 与云厂商文档的差异(必须先说清)

- 云厂商镜像存储是 DuckDB 原生文件(`mirror_storage_type = duckdb`);pg_lake 的存储是 Iceberg/Parquet(对象存储或本地文件)。镜像表实现为 `*_duckdb_sync` 的 pg_lake Iceberg 表。
- 云厂商 `USING duckdb` 列存表 在 pg_lake 里对应 `USING iceberg`。1.15 起 `src/ddl_hook.c` 把 `CREATE TABLE ... USING duckdb` 和 `CREATE TABLE ... USING duckdb AS SELECT` 改写成 `USING iceberg`,所以文档的写法可以直接用。pg_lake_sync 最后加载,它的 ProcessUtility 钩子先于 pg_lake_table 的钩子执行。仍有差异,都由 pg_lake_table 决定:
  - `ALTER COLUMN ... TYPE` 只支持 Iceberg 的类型提升:int2 → int4 → int8、float4 → float8,以及 scale 不变时加大 numeric 精度。其他改法都报错;
  - 不带精度的 `numeric` 原来存成 double precision。1.18 起,USING duckdb 表的这类列建成 `numeric(P,S)`,P、S 取 `pg_lake_table.unbounded_numeric_default_precision` / `_scale`(默认 38、9),`lake_sync.column_store_exact_numeric = off` 时恢复原行为;
  - `char(n)` 值原来带尾部空格存储,DuckDB 把它当作 VARCHAR 比较,下推后 `WHERE c = 'xy'` 匹配 0 行。1.18 起,USING duckdb 表的 `char(n)` 建成 `varchar(n)`,`lake_sync.column_store_char_as_varchar = off` 时保留 `char(n)`。
- 1.18 的类型改写(`src/ddl_hook.c` 的 `column_store_utility_handler`):
  - 挂在 pg_lake 的 utility 处理链上(`RegisterUtilityStatementHandler`),不在 ProcessUtility 钩子里改。pg_lake 把显式列、`LIKE`(展开后)和 CTAS(按目标列表)都转成 `CREATE FOREIGN TABLE ... SERVER pg_lake_iceberg`,再走一遍处理链。pg_lake_sync 最后加载、最后注册,所以它的处理器最先执行,能在 pg_lake 把 numeric 转成 double 之前改 ColumnDef。
  - 只改当前 USING duckdb 语句要建的那张表:ProcessUtility 钩子改写访问方法时记下 RangeVar(`CreatingColumnStore`),语句结束时恢复,(子)事务回滚时清空。`ALTER TABLE ... ADD COLUMN` 只对 `column_store_tables` 里登记的表改写。
  - 数组同样改写;domain、USING iceberg 表、同步镜像和已有列不变。CTAS 插入数据时走赋值转换:numeric 按 scale 四舍五入、超出精度报 overflow,char 转 varchar 去掉尾部空格。
  - 处理器总是返回 false,pg_lake 自己的处理器照常执行。
- 1.18 的登记函数:`lake_sync.register_column_store(regclass)` / `unregister_column_store(regclass)` 给 1.17 之前建的列存表补登记或取消登记。之后调用 C 函数 `column_store_invalidate` 发 relcache 失效,各会话的 router 缓存会立即重读,不用等 TTL。
- 1.17 起,UPDATE / DELETE 列存表要求整条下推(文档 Q3)。
  - 检查(`src/router.c` 的 planner 钩子):用 pg_lake_table 导出的 `CollectNotShippableObjects` 收集不能下推的对象,包括 heap 表、DuckDB 没有的函数和操作符、混用查询引擎;再加上 `WITH` 里的数据修改语句。出现任何一项就报 `require full query pushdown`。SQL 语法类原因不算,因为普通 DELETE 也会报 "Empty target list"。
  - 范围:只检查登记在 `lake_sync.column_store_tables` 里的表。`src/ddl_hook.c` 在 USING duckdb 建表之后登记,在 DROP / DROP OWNED 之后清理。清理不能放在 `sql_drop` 里,因为这个事件触发器不报告 pg_lake 外表。
  - 1.17 之前建的列存表没有登记,保持 pg_lake 原来的行为;1.18 起可用 `lake_sync.register_column_store` 补登记。
- 需要 `pgduck_server` 与 `pg_lake_iceberg.default_location_prefix`(可用本地路径或 MinIO 代替 S3)。

## 3. 扩展结构

```
pg_lake_sync/
  pg_lake_sync.control
  pg_lake_sync--1.0.sql      -- schema lake_sync、元数据表、函数、视图
  src/
    init.c                   -- GUC、hook 注册
    sync_catalog.c           -- lake_sync.sync_tables 读写
    sync_worker.c            -- 基于 base worker 的 apply worker
    sync_apply.c             -- 解码变更并写入 Iceberg 镜像
    router.c                 -- 自动路由(planner 改写)
    sync_status.c            -- 延迟/LSN 计算
```

## 4. 元数据

`lake_sync.sync_tables(heap_table_oid, mirror_table_oid, mirror_storage_type, sync_state, last_sync_time, last_sync_lsn, replication_slot_name, publication_name, error_message)`

`lake_sync.sync_status`(视图):schema_name, table_name, sync_state, sync_lag_seconds, last_sync_lsn, current_wal_lsn, replication_slot_name, publication_name。

1.15 新增:`sync_tables.spool_lsn`、`lake_sync.slot_pool(slot_name, publication_name, consumed_lsn, created_at)`、`lake_sync.change_spool(heap_table_oid, seq, lsn, data)`。

1.16 新增:`lake_sync.publication_publish_gencols(pub)`,PG 18 及以上给本扩展的发布设 `publish_generated_columns = stored`;`pool_prepare` 改为在 PG 18 及以上带这个选项建共享发布。

1.17 新增:`lake_sync.column_store_tables(relid, created_at)`,PUBLIC 只读;`lake_sync.on_sql_drop()` 改为 SECURITY DEFINER。1.9 起,非超级用户 DROP TABLE 会报 `permission denied for table pending_creates`。

1.18 新增:`lake_sync.register_column_store(regclass)`、`lake_sync.unregister_column_store(regclass)`(返回 boolean,未授予 PUBLIC)、内部函数 `lake_sync.column_store_invalidate(oid)`;GUC `lake_sync.column_store_exact_numeric`、`lake_sync.column_store_char_as_varchar`(USERSET,默认 on,由库定义,不依赖 schema 版本)。

## 5. 同步引擎

1. `create_sync(regclass)`:
   - 按需设置 REPLICA IDENTITY(1.14,`lake_sync.ensure_replica_identity`):NOTHING 且有主键设 DEFAULT,其余不足的情况设 FULL;无主键表按整行同步(每批累计每行净份数,落盘时按 NULL 安全的整行匹配重写份数);
   - 把表加入本库共享的 publication 和复制槽(1.15:`sync_pool_pub_<dboid>_0` / `sync_pool_slot_<dboid>_0`,记在 `lake_sync.slot_pool`,不存在时先建)。1.14 及以前每表一个 `lake_sync_pub_<oid>` / `lake_sync_<oid>`,升级后保留,执行 `reset_sync` 时迁到共享槽;
   - `LOCK TABLE heap IN SHARE MODE`,取 `pg_current_wal_insert_lsn()` 作为 `last_sync_lsn`;
   - 建 `<t>_duckdb_sync`(`CREATE TABLE ... (LIKE heap) USING iceberg`)并全量导入,再切换到增量。1.15 起按事务跳过:Begin 消息里提交记录的 LSN 小于 `last_sync_lsn` 的整个事务跳过。原来按单条变更的 LSN 比较会漏行,因为事务的第一条变更可能正好从上一次提交结束的位置开始。
2. apply worker(base worker):用 pgoutput 协议读逻辑复制流,按事务批量 INSERT/UPDATE/DELETE 写镜像;pg_lake 已支持 position/equality delete,可承接 UPDATE/DELETE。
   - 共享槽轮次(1.15):
     - 每轮在池锁(`LAKE_SYNC_POOL_LOCK_CLASS`,SQL 侧 `lake_sync.pool_lock_key()`)下 peek 一次共享槽,按 relid 分给成员表。分区表的变更带根表 relid,叶子分区的 Relation 消息忽略。
     - ACTIVE 且拿到表锁的成员各自一个事务 apply:先重放 `change_spool`,再处理本轮消息。
     - 其余成员(含本轮 apply 失败的),本轮消息写进 `change_spool` 并更新 `spool_lsn`。
     - 然后记 `slot_pool.consumed_lsn`,提交后另起事务 `pg_replication_slot_advance`。
     - 崩溃后重读同一批是幂等的:每张表按自己的 `last_sync_lsn` / `spool_lsn` 跳过已处理的事务。见 `test/runtime_verify_crash_window.sql`(分两阶段,在写完 spool、推进槽之前用 kill -9 让服务器崩溃恢复)。
   - 对池成员调 `force_sync` / `apply_changes_ex`:在调用方事务里跑一轮,本表 apply,其它成员 spool,由 worker 稍后 apply。之后 `advance_slot` 把共享槽推进到 `consumed_lsn`。
   - WAL 可见性:worker 的轮次和普通 `apply_changes` 只 peek 到 `pg_current_wal_flush_lsn()`,`synchronous_commit = off` 时刚提交的变更要等 walwriter 落盘后才读得到。`apply_changes_ex` 先 `XLogFlush(GetXLogInsertRecPtr())` 再读,所以 `force_sync` 返回时已经包含调用前提交的变更。
   - worker 每轮先跑共享槽轮次,再按表处理仍在用自己槽的旧表。
   - 列对应(1.14):按 Relation 消息里的列名把元组字段对应到 heap 列。pgoutput 不发送已删列;PG 17 及以前也不发送生成列。
   - 生成列:写镜像时按生成表达式计算。
   - PG 18 生成列(1.16):副本标识(无主键表的 FULL)含有未发布的 STORED 生成列时,heap 上的 UPDATE/DELETE 报错 `Replica identity must not contain unpublished generated columns`。现在 PG 18 及以上的发布都带 `publish_generated_columns = stored`(新建时带上;已有的由 `pool_prepare` 和 1.15→1.16 升级脚本补上)。收到的生成列在 `read_relation` 里按列名识别后忽略,不参与改名回退的按位置匹配;还没有 Relation 消息时,`read_row` 按列数判断变更里是否带生成列。
   - `ADD COLUMN ... DEFAULT` 之前的变更不带新列,用 heap 的 `attmissingval` 补。
   - 镜像缺列、无法安全对应的改名:报错让表进 ERROR,不写 NULL;由 `resume_sync` 重试本批,或用 `reset_sync` 重灌。
   - 每张表的 apply 持有会话级 advisory 锁(`LAKE_SYNC_LOCK_CLASS`)。会话锁在 abort 后仍然保留,所以 apply 出错时在 `PG_CATCH` 里先释放锁,再 `mark_table_error`,并用标志位保证只释放一次(`PG_TRY` 是 `do { } while (0)`,`continue` 只跳出宏,1.14 之前会重复释放并报 WARNING)。
3. 状态机:ACTIVE / PAUSED / ERROR;`pause_sync`、`resume_sync`、`reset_sync`(清镜像全量重导)、`force_sync`(阻塞到追上当前 LSN)、`rebuild_sync_tables('duckdb')`。
4. 前置参数:`wal_level=logical`、`max_replication_slots`、`max_wal_senders`、`shared_preload_libraries` 含 pg_extension_base。
5. 卸载清理(1.14,`src/ddl_hook.c`):`DROP EXTENSION pg_lake_engine CASCADE`、`DROP EXTENSION pg_lake_sync`、`DROP SCHEMA lake_sync CASCADE` 会连同 `sql_drop` 事件触发器和 `lake_sync` 函数一起删掉,原来复制槽和发布会残留。现在 ProcessUtility 钩子在执行 DROP 前以超级用户读出 `sync_tables` 和 `lake_sync.slot_pool`(1.15)里的槽名和发布名;执行后若 pg_lake_sync 已不存在,则在同一事务里 `DROP PUBLICATION IF EXISTS`,槽记入 `SlotsToDrop`(带子事务 ID),在 `XACT_EVENT_PRE_COMMIT` 时删除(槽的删除不是事务性的,所以放到提交前最后一步)。
   - `ROLLBACK`、`ROLLBACK TO SAVEPOINT`:对应条目被丢弃,槽和发布都保留;子事务提交时条目归入父事务。
   - `PREPARE TRANSACTION`:有待删槽时报错,拒绝 PREPARE。
   - 槽仍被占用:最多等 5 秒(50×100 ms),之后 WARNING 并保留,提示用 `pg_drop_replication_slot`。池成员在 `sync_tables` 里记的就是共享槽和共享发布,`slot_pool` 里又列了一遍,所以每个名字只登记一次(`append_unique_name`),否则被占用的槽要等两轮、告警两次。见 `test/runtime_verify_slot_busy_drop.sql`。
   - 只删 pg_lake_sync 时镜像表 `<t>_duckdb_sync` 保留;从 pg_lake_engine 级联时镜像随 pg_lake_table 一起删除。回归脚本 `test/runtime_verify_drop_extension.sql`(破坏性,只在临时库运行)。`DROP OWNED` 走同一路径,见 `test/runtime_verify_drop_owned.sql`。
6. 安装(1.15,`src/ddl_hook.c`):带 CASCADE 的 `CREATE EXTENSION pg_lake` 执行成功后,如果 pg_lake_sync 还没装,钩子在同一事务里用 SPI 执行 `CREATE EXTENSION IF NOT EXISTS pg_lake_sync`。不带 CASCADE 时不装(pg_dump 恢复不受影响),binary upgrade 和恢复模式下也不装。
7. 文档开关(1.15,`src/pg_lake_sync.c`):
   - `pg_lake.enabled` 和 `pg_lake_engine.duckdb_replication` 是 SIGHUP 参数。worker 的 `LightSleep` 收到 reload 后会重读配置,任一开关为 off 时跳过共享槽轮次和旧表的 apply,变更留在槽里。
   - `pg_lake_engine.enable_duckdb_features` 是 POSTMASTER 参数。为 off 时 `_PG_init` 用 `PGC_S_OVERRIDE` 把 `pg_lake_table.enable_full_query_pushdown` 设成 off。见 `test/runtime_verify_enable_duckdb_features.sql`(分三阶段,中间重启)。

## 6. 自动路由

- GUC:`lake_sync.auto_routing_enabled`、`lake_sync.routing_debug`。
- 在 planner_hook(链在 pg_lake 的 LakeTablePlanner 之前)中:对只读 SELECT,若所有涉及的 heap 表都有 ACTIVE 镜像且延迟小于阈值,则把 RangeTblEntry 的 relid 换为镜像表,再交给 pg_lake 的下推;否则保持原计划。
- 不路由的情形:写语句、事务内已写过该表(读自己的写)、镜像非 ACTIVE、延迟超阈值、SELECT FOR UPDATE。
- `routing_debug` 输出决策原因。
- 文档开关(1.15,`src/router.c`):
  - `pg_lake.enabled` 或 `pg_lake_table.enable_heap_query_pushdown` 为 off 时不路由。
  - `pg_lake_table.enable_heap_filter_pushdown` 为 off 时,带 WHERE 的查询不路由。
- 列号映射(1.15):heap 在 `create_sync` 之前删过列时,镜像建表不带这一列,两边列号不同。只换 relid 会让 Var 的列号越界,planner 崩溃(`add_vars_to_targetlist`)。现在换表前按列名建 `AttrMap`,依次处理:
  - 用 `map_variable_attnos` 改写整个查询,它会先复制查询,全部映射成功后才覆盖原查询;
  - 改写 `RTEPermissionInfo.selectedCols` 和 RTE 的 `eref`;
  - 列号一致时(通常情况)不做任何改动;
  - 以下情况不路由:镜像缺同名列、整行引用、带列别名、存在 `RTE_JOIN`(join RTE 里还记着输入列号)。
- char(n) 列(1.15):镜像里的 char(n) 值带尾部空格,DuckDB 把 bpchar 当成普通 VARCHAR,下推后 `WHERE c = 'xy'` 匹配不到行,`c::text` 也会保留空格。router 根据 `RTEPermissionInfo.selectedCols` 判断:查询引用了 char(n) 列(包括 char(n) 上的 domain、char(n)[] 和整行引用)时留在 heap 上,只用其他列的查询照常路由。
- 列类型不同(1.15,`query_uses_unroutable_column`,和 char(n) 共用一个检查):pg_lake 把不带精度的 numeric 和精度大的 numeric(p,s) 存成 double precision。查询引用的列在 heap 和镜像上的基础类型不同,且两个方向都不能二进制转换时,查询留在 heap。varchar 和 text 这类组合照常路由。
- 排序规则(1.15,`collation_sensitive_walker`):DuckDB 按字节比较文本。以下情况整条语句留在 heap:
  - 用非 C 排序规则做依赖顺序的操作:`<`、`<=`、`>`、`>=`、ORDER BY、窗口 ORDER BY、min/max、聚合内 ORDER BY、GREATEST/LEAST、行比较、ILIKE、`~*`;
  - 用到非确定性排序规则。

  检查遍历整条语句,包括子查询、CTE 和 SubLink,因为外层 ORDER BY 会和被路由的子查询一起下推。每次 planner 调用只检查一次(`RouteTopQuery`),只在有表要路由时才做。
- 增量 apply 的类型转换(1.15,`src/pg_lake_sync.c`):`load_relinfo` 读取 `atttypmod`,生成的转换用 `format_type_with_typemod`。之前用 `format_type_be`,`::character` 就是 char(1),增量写入的 char(5) 值会被截成 1 个字符。

## 7. 风险

- 镜像与 heap 的一致性:自动路由读到的是最终一致数据,需要事务内读写保护与延迟阈值。
- 逻辑复制到 Iceberg 的写入放大:小批量会产生大量小文件,需要批量合并窗口并配合 pg_lake 的 vacuum compaction。
- 复制槽占用与 WAL 堆积:ERROR/PAUSED 太久会撑爆磁盘,需要告警。
- 版本:本地构建和回归测试用的是 PG 16.15 + pg_lake 3.8(macOS、moto S3、pgduck_server),云厂商文档是 18.x;其他 PG 版本未测,pg_lake 当前支持范围以其 README 为准。

## 8. 里程碑

- M1:元数据 + create_sync 全量 + 增量 apply + sync_status
- M2:pause/resume/reset/force_sync + 错误恢复
- M3:自动路由 + routing_debug
- M4:pytest 回归,沿用 pg_lake 的测试框架
