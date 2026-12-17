# 《DuckDB 加速功能》勘误与补充说明

- 对照文档：仓库根目录《DuckDB 加速功能.md》（sha1 前缀 `f6cc3392dd69`），下文行号以这个版本为准。规格文件本身不改，差异记在这里。
- 对照实现：本分支 pg_lake_sync 1.18，pg_lake 3.8。
- 验证环境：本地 PG 16.15（1.18）；远端 PG 18.3（1.17）。
- 标注：**实测** 表示有测试或手工复现；**按代码** 表示只读了实现，没有专门的用例。依据栏里的编号指 `docs/duckdb-doc-gap-checklist.md` 的条目。

---

## 一、前置配置、安装与版本

**E1 复制槽数量（第 15 行，第 1253~1268 行）**
- 文档：同步表共享复制槽池，预留 10~16 个槽通常足够。
- 实际：每个库只有一个共享槽 `sync_pool_slot_<库 OID>_0` 和一个发布 `sync_pool_pub_<库 OID>_0`。文档示例 `sync_pool_slot_5_0` 里的 5 就是库 OID。槽数不随表数增加，等于「有同步表的库数」，再加上 1.14 及以前建的、还没用 `reset_sync` 迁到共享槽的单表槽 `lake_sync_<oid>`。
- `drop_sync` 和 `DROP TABLE` 只把表移出共享发布。共享槽要等卸载 pg_lake_sync 时才删除。
- 容量（实测，`test/capacity_sync_tables.sh`，本地 PG 16.15，`batch_size = 10000`，`poll_interval_ms = 1000`）：
  - 100 张表：只占 1 个槽。`create_sync` 共 4.2 s，约每张 0.04 s。空闲时单行延迟约 1.0~1.1 s。32000 行变更在最后一次写入后 19.3 s 全部追平，spool 一直为 0，期间 `sync_lag_seconds` 最大 10。heap 与镜像都是 18003 行。
  - 500 张表：仍只占 1 个槽。`create_sync` 共 19.6 s，仍约每张 0.04 s。空闲时单行延迟 0.7~1.3 s。160000 行变更在最后一次写入后 96.3 s 追平，spool 一直为 0，期间 `sync_lag_seconds` 最大 14。heap 与镜像都是 90003 行。
  - 吞吐：两组都约为每秒 1660 行变更（32000 / 19.3 s，160000 / 96.3 s）。追平时间随变更总量线性增长，与表数无关；单行延迟也不随成员数变化。瓶颈在 worker 逐表写 Iceberg 镜像（每个成员一个事务），不在读共享槽。多个池槽仍由同一个 worker 串行 apply，不会更快，所以没有实现多槽池。
  - 结论：「预留 10~16 个槽」对本实现足够且偏多。实际需要的槽数是「有同步表的库数」加上未迁移的旧单表槽。
- 依据：G1。

**E2 后台进程数（第 17 行）**
- 文档：每个 database 共用 1 个 apply worker。
- 实际：每个库有 1 个常驻同步 worker（`application_name = 'pg_lake_sync worker'`），这点与文档一致。另外，`create_sync`、`reset_sync`、`force_sync` 执行期间各占 1 个临时 task worker，写镜像时还会经 pg_extension_base 起 attached worker。并发执行这些操作时，`max_worker_processes` 要留出相应余量（按代码）。

**E3 扩展版本号（第 125~134 行）**
- 文档：pg_lake 系列是 3.2~3.5，pg_lake_sync 是 3.2。
- 实际：pg_lake 系列都是 3.8。pg_lake_sync 独立编号，当前是 1.18（实测）。

**E4 `lake.version()`（第 142~151 行）**
- 格式是 `<分支> (<提交号>)`，取自构建时的 git 信息。远端从 git 检出构建，返回 `main (a573f203)`。不是 git 检出的构建返回 ` ()`。这是构建环境的问题，不是功能差异（实测，C18）。

**E5 级联卸载的对象数（第 166~171 行）**
- 文档：`drop cascades to 5 other objects`。
- 实际：库里有同步表时是 6 个，多出来的是镜像外表 `<t>_duckdb_sync`（实测）。没有同步表时应为 5 个，这是推算。卸载时共享槽和发布一起删除（实测，C18）。
- 另外，`CREATE EXTENSION pg_lake CASCADE` 会带上 pg_lake_sync（1.15 起），只在带 CASCADE 时这样做（实测，C18）。

---

## 二、同步表

**E6 镜像和列存表的实际存储（第 184~185、189、610 行）**
- 文档：列存表是「纯 DuckDB foreign table」，镜像是「DuckDB 镜像表」。
- 实际：两者都是 pg_lake 的 Iceberg 外表（server `pg_lake_iceberg`，`relkind = 'f'`），数据是对象存储上的 Parquet 文件，需要设置 `pg_lake_iceberg.default_location_prefix`。DuckDB（pgduck_server）只是执行引擎。
- `mirror_storage = 'duckdb'` 和 `'iceberg'` 用的是同一种存储，区别只在 `sync_tables.mirror_storage_type` 这一列（实测，C5）。

**E7 `CREATE TABLE ... USING sync` 后镜像异步创建（第 197~232 行）**
- 语句返回时，`sync_tables` 里还没有这张表，镜像也还不存在。镜像由同步 worker 在下一轮创建（约一个 `poll_interval_ms`）。
- 需要马上用镜像时，先执行 `force_sync`（实测，C7）。

**E8 重复 `create_sync` 之后的建议（第 259~263 行）**
- 报错文本与文档一致（实测）。
- 「请先 `reset_sync` 释放当前同步关系」这句与实现不符：`reset_sync` 是原地清空镜像再全量重导，不解除同步关系。只想重建镜像时直接 `reset_sync` 即可。要解除同步用 `lake_sync.drop_sync(regclass)`（按代码；`reset_sync` 之后再 `create_sync` 没有单独测）。

**E9 `create_sync` 的步骤顺序（第 302~311 行）**
- 实际顺序：检查（TEMP、UNLOGGED、分区子表、`wal_level`）→ 按需设置 REPLICA IDENTITY → 加入共享发布并标记 `INITIALIZING` → 确认共享槽存在 → `LOCK TABLE ... IN SHARE MODE` 并取当前 LSN → 建镜像并全量导入 → `ACTIVE`。
- 复制槽和发布在导入之前就绪，文档写的是导入之后。效果相同：加锁时的 LSN 之前的变更进导入，之后的走复制槽（实测，C5，含并发写入）。

**E10 无主键表（第 53 行）**
- 文档：无主键且有 UPDATE / DELETE 时，须提前设置 REPLICA IDENTITY FULL。
- 实际：`create_sync` 会自动设置，并打印 `set REPLICA IDENTITY FULL on table ...`，不需要提前手动设（实测，C6）。
- PG 18 上表有 STORED 生成列时，发布会自动设置 `publish_generated_columns = stored`，否则 PG 18 会拒绝这张表的 UPDATE / DELETE（实测，C25）。

---

## 三、列存表（`USING duckdb`）

**E11 `char(n)` 和不带精度的 `numeric`（第 366~376 行）**
- 1.18 起（实测，`test/runtime_verify_using_duckdb.sql` 第 2b、2c 段）：
  - `char(n)` 建成 `varchar(n)`，写入时去掉尾部空格，`WHERE c = 'xy'` 结果与 PostgreSQL 一致。用 `lake_sync.column_store_char_as_varchar = off` 关闭。
  - 不带精度的 `numeric` 建成 `numeric(38,9)`：小数第 10 位起四舍五入，整数部分超过 29 位报 `numeric field overflow`。用 `lake_sync.column_store_exact_numeric = off` 关闭，关闭后回到 pg_lake 原来的 `double precision`。
  - 两项都会打 NOTICE，也作用于对应的数组类型。
- 适用范围：显式列、`LIKE`、CTAS、`ALTER TABLE ... ADD COLUMN`。
- 不适用：domain 类型、`USING iceberg`、同步表镜像、1.18 之前建好的列。
- 1.18 之前建的表：`char(n)` 值带尾部空格，按 VARCHAR 比较时 `c = 'xy'` 匹配 0 行；不带精度的 `numeric` 是 double。

**E12 CTAS 示例（第 440~455 行）**
- 示例输出 `100.000 / 200.000` 和上文 `sales` 的数据（1.5 / 2.3）对不上。
- 表达式列 `sum(price*100)` 的类型取决于 `price` 的类型。`price` 是不带精度的 `numeric` 时，1.18 起该列是 `numeric(38,9)`，显示 9 位小数；1.18 之前是 double，例如 `229.99999999999997`。类型是实测的，显示值是按类型推算的。

**E13 `ALTER COLUMN ... TYPE`（第 482、519~537 行）**
- 只支持 Iceberg 允许的类型提升：`int2 → int4 → int8`、`float4 → float8`、同一 scale 下增大 `numeric` 精度。其他改法报 `not supported`。
- 所以文档的 `ALTER COLUMN price TYPE numeric(10,2)` 只在 `price` 原来是 `numeric(p,2)` 且 `p ≤ 10` 时成功（实测，G4 差异 1）。

**E14 `require full query pushdown`（第 574~576 行，Q3 第 1320~1335 行）**
- 只对登记在 `lake_sync.column_store_tables` 里的表生效：
  - 1.17 起用 `USING duckdb` 新建的表自动登记。
  - 1.17 之前建的表要用 `lake_sync.register_column_store(regclass)` 登记（1.18，超级用户），用 `unregister_column_store` 取消。登记后所有会话立即生效。
  - `USING iceberg` 建的表不检查（实测）。
- 登记只控制这项检查，不会改已有列的类型。

---

## 四、刷新与维护 API

**E15 `force_sync` 的工作方式（第 643 行，Q1 第 1274 行）**
- 文档：通知 apply worker 刷新缓冲区并等待。
- 实际：`force_sync` 不依赖常驻 worker。它在自己的 task worker 里循环 apply，直到追平调用时的 LSN，常驻 worker 没运行时也能完成（实测，C16）。
- `max_rounds` 默认 1000，达到上限时报错，不返回 `f`。表处于 ERROR 时报 `... is in state ERROR; resume_sync first`（实测）。

**E16 `resume_sync`（第 645 行，Q2 第 1298 行）**
- 文档：内部会重启 apply worker。
- 实际：只把状态改回 `ACTIVE` 并清空 `error_message`，由 worker 在下一轮重试失败的那一批，不会重启 worker。spool 里积压的变更会先重放（实测，C4、G1）。

**E17 `reset_sync` 示例里的 `pg_sleep(3)`（第 743 行）**
- 不需要：`reset_sync` 会等 task worker 完成后才返回，返回时表已经是 `ACTIVE`（按代码）。

---

## 五、查询路由

**E18 路由规则的补充（第 848~854 行）**

以下情况即使开了路由也留在 heap，`routing_debug` 会给出原因（实测，C20~C24）：
- 查询引用了同步表的 `char(n)` 列。同步表镜像仍保留尾部空格，1.18 的转换不作用于镜像。
- 查询引用的列在镜像上类型不同，例如不带精度的 `numeric` 在镜像上是 double。
- 库的排序规则不是 C，而查询按文本排序或做范围比较（`<`、`ORDER BY`、`min` / `max`、`ILIKE` 等），或者用到非确定性排序规则。写 `COLLATE "C"` 后照常路由。
- heap 在 `create_sync` 之前删过列，两边列号不同时，以下写法留在 heap：整行引用、带列别名、显式 `JOIN ... ON`。

**E19 `pg_lake_engine.enable_duckdb_features` 等开关（第 999、1074 行）**
- 这个参数由 pg_lake_sync 定义（默认 on，context postmaster）。设为 off 并重启后，`pg_lake_table.enable_full_query_pushdown` 会被强制设为 off，效果与文档一致（实测，C11）。
- `pg_lake.enabled`、`pg_lake_engine.duckdb_replication`、`pg_lake_table.enable_heap_query_pushdown`、`pg_lake_table.enable_heap_filter_pushdown` 也由 pg_lake_sync 定义（实测，C14）。
- 如果以后 pg_lake 自己定义了同名参数，两边会冲突。

---

## 六、盘点与监控 SQL

**E20 全库列存表清单（第 1170~1176 行）**
- 这条 SQL 按名字后缀排除镜像，用户自己建的、名字以 `_duckdb_sync` 结尾的列存表会被漏掉。
- 建议改用 `c.oid NOT IN (SELECT mirror_table_oid FROM lake_sync.sync_tables)` 排除镜像。也可以查 `lake_sync.column_store_tables`，但它只包含已登记的表（按代码）。

**E21 全库表类型汇总（第 1204 行）**
- 只排除了 `lake_sync` 和 `lake_engine`，pg_lake 自己的 `extension_base`、`lake_iceberg`、`lake_table` 目录表以及 `pg_temp_*` 也会作为 `plain heap` 列出（实测，C19）。

---

## 七、常见问题

**E22 `wal_level` 不是 logical（Q1 第 1275 行）**
- 文档第 14 行说「将报错」，Q1 说「force_sync 会挂住」。实测是报错，不会挂住（C15）：
  - `create_sync` 报 `wal_level must be logical (restart required)`，不留任何残留。
  - 对未同步的表调用 `force_sync`，报 `table ... is not synced`。
  - 已有逻辑复制槽时把 `wal_level` 降到 replica，PostgreSQL 会拒绝启动（`FATAL: logical replication slot ... exists, but wal_level < logical`）。降级前要先卸载扩展，或删掉复制槽。

**E23 查后台 worker 的 SQL（Q1 第 1288 行）**
- `backend_type = 'background worker'` 计数为 0。同步 worker 的 `backend_type` 是 `pg base extension worker`。
- 要查同步 worker，改用 `application_name = 'pg_lake_sync worker'`（本地和远端都实测）。

---

## 八、文档没有提到的行为

- **其他 GUC**：
  - `lake_sync.batch_size`（10000，sighup）、`lake_sync.poll_interval_ms`（1000，sighup）、`lake_sync.max_lag_seconds`（30，user）、`lake_sync.route_cache_ttl_ms`（1000，user）。
  - 1.18 新增 `lake_sync.column_store_exact_numeric` 和 `lake_sync.column_store_char_as_varchar`（都是 on，user）。
  - 空闲时单行变更进入镜像的延迟约等于 `poll_interval_ms`（见 E1）。
- **`lake_sync.drop_sync(regclass)`**：解除同步，heap 保留。
- **NOLOGIN 角色**：PG 17 以前，当前角色是 NOLOGIN 时写不了镜像。这是 pg_extension_base 的限制，本仓库改不了（C26）。
- **镜像存储**：仍是 Iceberg 外表，不是 DuckDB 原生文件（见 E6）。
