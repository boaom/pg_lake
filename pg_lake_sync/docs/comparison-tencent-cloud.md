# pg_lake_sync 与腾讯云 PG 入湖方案对比

> 写于 2026-12-15，对应 pg_lake_sync 1.11。
> pg_lake_sync 一列来自仓库源码（SQL 脚本、`src/*.c`、`DESIGN.md`）和服务器实测（`test/doc_alignment.sql` 在 1.10 / 1.11 上各连续跑 3 遍）。
> **腾讯云一列是按一般认知写的，没有联网查证**。产品名、功能、限制和计费方式都要以腾讯云官方文档为准，用之前请逐项核对。

## 1. 对比对象

- **pg_lake_sync**：建在 Snowflake-Labs/pg_lake 之上的 PG 扩展，通过逻辑解码把 heap 表同步到 Iceberg mirror（`<table>_duckdb_sync`），可以选择把只读查询自动路由到 mirror，再由 pg_lake/pgduck_server（DuckDB）下推执行。
- **腾讯云**：通常是几个产品组合起来用：TencentDB for PostgreSQL（源库）+ DTS 或流计算 Oceanus（Flink CDC）做增量同步 + 数据湖计算 DLC（COS 上的 Iceberg）做存储和查询。

## 2. 功能对比

| 维度 | pg_lake_sync 1.11 | 腾讯云（DTS / Oceanus + DLC，待核实） |
|---|---|---|
| 部署形态 | PG 扩展 + pgduck_server；需要 `wal_level=logical` 和 `shared_preload_libraries` | 托管服务，分别开通和配置多个产品 |
| 同步机制 | 每张表一个 pgoutput 逻辑复制槽 + publication；后台 apply worker 按 `lake_sync.poll_interval_ms`（默认 1000ms）轮询，每轮最多处理 `lake_sync.batch_size`（默认 10000）条变更 | DTS 或 Flink CDC 读 WAL，持续写入 Iceberg |
| 一致性保证 | 先提交 apply，再单独推进复制槽；崩溃后会重放，用 `last_sync_lsn` 过滤，重放是幂等的 | 平台提供断点续传，具体语义看产品文档 |
| 初始全量 | `create_sync` 建 mirror，再全量 `INSERT … SELECT`；全量和建槽不是原子的，重叠部分靠 upsert 保证幂等 | 全量 + 增量一体化 |
| 表要求 | 必须有主键；未修改的 TOAST 列要求 `REPLICA IDENTITY FULL` | 一般也要求主键，或做相应配置 |
| 目标存储 | pg_lake Iceberg 表（Parquet + metadata），放在任意 S3 兼容存储；`'duckdb'` 是 `'iceberg'` 的别名 | COS 上的 Iceberg（DLC） |
| 写入方式 | 每行 upsert = DELETE + INSERT，会产生较多小文件，要靠 pg_lake vacuum/compaction 合并 | 通常有批量提交和合并机制 |
| 管理接口 | SQL：`create_sync`、`pause_sync`/`resume_sync`、`force_sync`、`reset_sync`、`drop_sync`、`rebuild_sync_tables`、`sync_acl` | 控制台 / API |
| 状态和监控 | `lake_sync.sync_status` 视图（状态、LSN、`sync_lag_seconds`）、`get_sync_lag()`、`sync_tables.error_message`；**没有内置告警** | 云监控指标 + 告警 |
| 状态机 | INITIALIZING / ACTIVE / PAUSED / ERROR | 任务状态由平台管理 |
| 查询 | 在同一个 PG 里直接查；打开 `lake_sync.auto_routing_enabled` 后，planner hook 会把符合条件的只读 SELECT 改写到 mirror，再下推给 DuckDB | 要通过 DLC / Presto / Spark 查，和 PG 是两个系统 |
| 路由规则 | 每条查询要么全部路由，要么都不路由：涉及的同步表都必须是 ACTIVE 且延迟 ≤ `max_lag_seconds`（默认 30s）；写语句、FOR UPDATE/SHARE、本事务写过的表都不路由；`routing_debug` 会输出决策原因 | 没有这种透明路由，业务要自己选查哪个库 |
| 权限 | `sync_acl` 把源表的 GRANT 同步到 mirror | 在 CAM / DLC 里单独授权 |
| 删表 / DDL | 1.9 起，`sql_drop` event trigger 会清理槽、publication、mirror 和元数据行；**ALTER TABLE 不同步** | 部分 DDL 同步，看具体链路 |
| 并发安全 | 每张表一把 advisory lock（1.10 / 1.11）：worker 用 session 锁、拿不到就跳过这一轮；force/reset 用 session 锁并会等待；drop 和删表触发器用 xact 锁 | 平台内部处理 |
| 高可用 | 自己运维；主备切换后复制槽怎么办**没有测过** | 托管，自带 HA |
| 升级 | SQL 升级脚本从 1.0 到 1.11 每一步都有；改了 C 代码要重启 PG | 平台负责升级 |
| 成本 | 只有 PG 主机 + 对象存储 | DTS 规格 / Oceanus CU / DLC 计算量（待核实） |
| 厂商锁定 | 不锁定 | 绑定腾讯云 |

## 3. 已验证的范围（2026-12-15）

- `doc_alignment.sql` 覆盖文档里的同步 API，在 1.10 和 1.11 上各连续跑 3 遍，结果一致：只有两个预期内的错误，没有遗留对象，日志里没有 crash、FATAL 或 deadlock。
- task worker 改用 libpq 回连之后，没有再出现 SIGSEGV。
- DuckDB 对 S3 的 glob 连续 10 次结果一致。

## 4. 主要差距和风险

1. **规模**：只测过单会话、按顺序执行，没有在持续写入时做并发压测，也没有测过大表，没有做数据一致性校验。
2. **小文件**：逐行 DELETE + INSERT 会放大写入，需要批量合并和定期 compaction。
3. **WAL 堆积**：表长时间处于 PAUSED 或 ERROR，复制槽会一直留着 WAL，可能撑满磁盘，目前没有告警。
4. **DDL**：ALTER TABLE 不同步，改表结构之后要 `reset_sync`。
5. **HA**：主备切换后复制槽能不能保留，没有验证。
6. **手动 CALL 出错**：直接 `CALL force_sync_proc/reset_sync_proc` 出错时，session 锁要等会话断开才释放，在这之前 worker 会一直跳过这张表。
7. **reset_sync**：在大表上会长时间持有事务。

## 5. 适用场景

- **pg_lake_sync 适合**：想在 PG 内部做 HTAP 或轻量分析、希望查询对业务透明（自动路由）、权限跟着源表走、不想被厂商锁定的场景。
- **腾讯云方案适合**：需要托管 HA、监控告警、大规模生产链路，而且可以接受分析查询放在另一个系统里的场景。

## 6. 建议的补齐顺序

1. 并发压测 + 源表和 mirror 的数据一致性校验
2. 复制槽积压和 ERROR 状态的监控告警（按 `sync_status` 和 `pg_replication_slots` 的 retained WAL）
3. 批量写入 + compaction 策略
4. ALTER TABLE 同步
5. 主备切换测试
