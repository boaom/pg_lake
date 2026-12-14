# pg_lake

PostgreSQL extensions for DuckDB/Iceberg acceleration, plus the sync layer that
mirrors heap tables into columnar storage.

## Layout

```
pg_lake_sync/          sync extension: heap -> mirror, logical decoding, routing
```

`pg_lake_sync` needs the pg_lake headers at build time. Place this repository next
to a pg_lake checkout so the tree looks like:

```
<root>/pg_lake_sync
<root>/pg_lake/pg_extension_base/include
<root>/pg_lake/pg_lake_engine/include
<root>/pg_lake/pg_lake_table/include
<root>/pg_lake/pg_lake_iceberg/include
```

Override the header location with `PG_LAKE_DIR=/path/to/pg_lake` if your layout differs.

## Build

```sh
cd pg_lake_sync
make PG_CONFIG=/path/to/pg_config
make install
```

The extension is preloaded, so add it to `shared_preload_libraries` and set
`wal_level = logical` before first use.

## Versions

Current extension version: **1.6**. Upgrade scripts are kept for every step from 1.0,
so existing installations can `ALTER EXTENSION pg_lake_sync UPDATE`.
