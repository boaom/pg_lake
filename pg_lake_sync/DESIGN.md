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
- 云厂商 `USING duckdb` 列存表 在 pg_lake 里对应 `USING iceberg`。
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

## 5. 同步引擎

1. `create_sync(regclass)`:
   - 要求主键或 REPLICA IDENTITY FULL;
   - 建 `<t>_duckdb_sync`(`CREATE TABLE ... (LIKE heap) USING iceberg`);
   - 建 publication 与共享复制槽池里的槽,记录起始 LSN;
   - 一致性快照全量导入,再切换到增量。
2. apply worker(base worker):用 pgoutput 协议读逻辑复制流,按事务批量 INSERT/UPDATE/DELETE 写镜像;pg_lake 已支持 position/equality delete,可承接 UPDATE/DELETE。
3. 状态机:ACTIVE / PAUSED / ERROR;`pause_sync`、`resume_sync`、`reset_sync`(清镜像全量重导)、`force_sync`(阻塞到追上当前 LSN)、`rebuild_sync_tables('duckdb')`。
4. 前置参数:`wal_level=logical`、`max_replication_slots`、`max_wal_senders`、`shared_preload_libraries` 含 pg_extension_base。

## 6. 自动路由

- GUC:`lake_sync.auto_routing_enabled`、`lake_sync.routing_debug`。
- 在 planner_hook(链在 pg_lake 的 LakeTablePlanner 之前)中:对只读 SELECT,若所有涉及的 heap 表都有 ACTIVE 镜像且延迟小于阈值,则把 RangeTblEntry 的 relid 换为镜像表,再交给 pg_lake 的下推;否则保持原计划。
- 不路由的情形:写语句、事务内已写过该表(读自己的写)、镜像非 ACTIVE、延迟超阈值、SELECT FOR UPDATE。
- `routing_debug` 输出决策原因。

## 7. 风险

- 镜像与 heap 的一致性:自动路由读到的是最终一致数据,需要事务内读写保护与延迟阈值。
- 逻辑复制到 Iceberg 的写入放大:小批量会产生大量小文件,需要批量合并窗口并配合 pg_lake 的 vacuum compaction。
- 复制槽占用与 WAL 堆积:ERROR/PAUSED 太久会撑爆磁盘,需要告警。
- 版本:沙箱是 PG 17.12,云厂商文档是 18.x;pg_lake 当前支持范围以其 README 为准。

## 8. 里程碑

- M1:元数据 + create_sync 全量 + 增量 apply + sync_status
- M2:pause/resume/reset/force_sync + 错误恢复
- M3:自动路由 + routing_debug
- M4:pytest 回归,沿用 pg_lake 的测试框架
