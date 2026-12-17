#!/usr/bin/env bash
# Capacity test of the shared replication slot pool (1.15+): N synced tables in
# one database, all read through the database's single pool slot by its one
# sync worker.
#
# Measures:
#   - create_sync time for N tables
#   - single-row latency (insert on the heap -> row visible in the mirror) with
#     N idle members, before and after the bulk load
#   - catch-up time after a bulk load to every table (insert ROWS rows, update
#     half of them, delete a tenth), with the spool size and the largest
#     sync_lag_seconds seen while catching up
#   - heap = mirror (row count and sum(v)) for every table afterwards
#
# "Caught up" = a marker row committed after the bulk load is in its mirror,
# slot_pool.consumed_lsn >= the marker table's last_sync_lsn and change_spool is
# empty: the slot is read in commit order and the spool and consumed_lsn are
# written in one transaction, so every earlier transaction is applied.
#
# It creates database $DB (default pls_cap_$N) and drops it at the end unless
# KEEP=1 (on failure it is kept for inspection). It changes no server setting.
# Run against a server with pg_lake and pg_lake_sync preloaded and a default
# Iceberg location set, for example:
#
#   PSQL="psql -X -h /tmp -p 5432 -U <superuser>" N=100 ROWS=200 \
#     pg_lake_sync/test/capacity_sync_tables.sh
set -uo pipefail

N=${N:-100}
ROWS=${ROWS:-200}
GROUP=${GROUP:-50}          # tables written per transaction
TIMEOUT=${TIMEOUT:-1800}    # seconds to wait for the catch-up
PSQL=${PSQL:-psql -X}
DB=${DB:-pls_cap_$N}
WORK=$(mktemp -d "${TMPDIR:-/tmp}/pls_cap.XXXXXX")

now() { perl -MTime::HiRes=time -e 'printf "%.3f\n", time'; }
since() { local n; n=$(now); perl -e 'printf "%.2f\n", $ARGV[1] - $ARGV[0]' "$1" "$n"; }
older_than() { local n; n=$(now); perl -e 'exit(($ARGV[1] - $ARGV[0]) > $ARGV[2] ? 0 : 1)' "$1" "$n" "$2"; }
q() { $PSQL -d "$DB" -qAt -v ON_ERROR_STOP=1 "$@"; }
die() { echo "capacity_sync_tables: FAIL: $* (database $DB kept for inspection, work files in $WORK)" >&2; exit 1; }

# ---- setup ---------------------------------------------------------------
$PSQL -d postgres -q -v ON_ERROR_STOP=1 -c "DROP DATABASE IF EXISTS $DB WITH (FORCE)" \
      -c "CREATE DATABASE $DB" || die "cannot create database $DB"
q -c "CREATE EXTENSION pg_lake CASCADE" -c "CREATE EXTENSION IF NOT EXISTS pg_lake_sync CASCADE" \
  || die "cannot create the extensions"
echo "N=$N ROWS=$ROWS GROUP=$GROUP db=$DB pg_lake_sync $(q -c "SELECT extversion FROM pg_extension WHERE extname = 'pg_lake_sync'")" \
     "batch_size=$(q -c 'SHOW lake_sync.batch_size') poll_interval_ms=$(q -c 'SHOW lake_sync.poll_interval_ms')"

{
  echo "CREATE TABLE cap_marker (id int PRIMARY KEY);"
  for ((i = 1; i <= N; i++)); do
    echo "CREATE TABLE cap_$i (id int PRIMARY KEY, v int NOT NULL, t text);"
  done
} > "$WORK/tables.sql"
q -f "$WORK/tables.sql" || die "cannot create the tables"

# ---- create_sync, one table per transaction ------------------------------
{
  for ((i = 1; i <= N; i++)); do echo "SELECT lake_sync.create_sync('cap_$i');"; done
  echo "SELECT lake_sync.create_sync('cap_marker');"
} > "$WORK/sync.sql"
t=$(now)
q -o /dev/null -f "$WORK/sync.sql" || die "create_sync failed"
t_create=$(since "$t")

read -r active pools legacy <<<"$(q -F' ' -c "
  SELECT count(*) FILTER (WHERE s.sync_state = 'ACTIVE'),
         (SELECT count(*) FROM lake_sync.slot_pool),
         count(*) FILTER (WHERE NOT EXISTS (SELECT 1 FROM lake_sync.slot_pool p
                                            WHERE p.slot_name = s.replication_slot_name))
  FROM lake_sync.sync_tables s")"
[ "${active:-}" = $((N + 1)) ] || die "$active of $((N + 1)) tables ACTIVE after create_sync"
[ "$pools" = 1 ] || die "$pools pool slots, expected 1"
[ "$legacy" = 0 ] || die "$legacy tables are not in the slot pool"
echo "create_sync: $((N + 1)) tables in ${t_create}s ($(perl -e 'printf "%.2f", $ARGV[0] / $ARGV[1]' "$t_create" $((N + 1)))s/table), 1 pool slot"

# ---- single-row latency --------------------------------------------------
latency() {   # table id -> seconds until the row is in the mirror
  local tbl=$1 id=$2 t c
  t=$(now)
  q -c "INSERT INTO $tbl (id, v, t) VALUES ($id, 0, 'latency')" || die "insert into $tbl"
  while :; do
    c=$(q -c "SELECT count(*) FROM ${tbl}_duckdb_sync WHERE id = $id") || die "cannot read ${tbl}_duckdb_sync"
    [ "$c" = 1 ] && break
    older_than "$t" 120 && die "row $id of $tbl not in the mirror after 120 s"
    sleep 0.1
  done
  since "$t"
}
lat_samples() {   # label first-id
  local out="" l k=0 tbl
  for tbl in cap_1 "cap_$(((N + 1) / 2))" "cap_$N"; do
    k=$((k + 1))
    l=$(latency "$tbl" $(($2 + k))) || exit 1
    out="$out $l"
  done
  echo "$1 single-row latency (s):$out"
}
sleep 3
lat_samples "idle, $((N + 1)) members," 1000000

# ---- bulk load to every table --------------------------------------------
{
  for ((s = 1; s <= N; s += GROUP)); do
    echo "BEGIN;"
    for ((i = s; i < s + GROUP && i <= N; i++)); do
      echo "INSERT INTO cap_$i SELECT g, g, md5(g::text) FROM generate_series(1, $ROWS) g;"
    done
    echo "COMMIT;"
  done
  for ((s = 1; s <= N; s += GROUP)); do
    echo "BEGIN;"
    for ((i = s; i < s + GROUP && i <= N; i++)); do
      echo "UPDATE cap_$i SET v = v + 1, t = 'u' WHERE id % 2 = 0 AND id <= $ROWS;"
      echo "DELETE FROM cap_$i WHERE id % 10 = 0 AND id <= $ROWS;"
    done
    echo "COMMIT;"
  done
} > "$WORK/bulk.sql"
changes=$((N * ROWS + N * (ROWS / 2) + N * (ROWS / 10)))
t0=$(now)
q -f "$WORK/bulk.sql" || die "bulk load failed"
t_write=$(since "$t0")
q -c "INSERT INTO cap_marker VALUES (1)" || die "cannot insert the marker"
t1=$(now)
echo "bulk load: $changes row changes in ${t_write}s"

# ---- wait for the catch-up -----------------------------------------------
max_spool=0; max_lag=0; polls=0
while :; do
  polls=$((polls + 1))
  m=$(q -c "SELECT count(*) FROM cap_marker_duckdb_sync") || die "cannot read the marker mirror"
  read -r spool lag notactive caught <<<"$(q -F' ' -c "
    SELECT (SELECT count(*) FROM lake_sync.change_spool),
           coalesce((SELECT max(sync_lag_seconds) FROM lake_sync.sync_status), 0),
           (SELECT count(*) FROM lake_sync.sync_tables WHERE sync_state <> 'ACTIVE'),
           coalesce((SELECT p.consumed_lsn FROM lake_sync.slot_pool p) >=
                    (SELECT s.last_sync_lsn FROM lake_sync.sync_tables s
                     WHERE s.heap_table_oid = 'cap_marker'::regclass), false)")"
  [ -n "${caught:-}" ] || die "cannot read the sync state"
  echo "$(since "$t1") marker=$m spool=$spool max_lag=$lag not_active=$notactive caught=$caught" >> "$WORK/catchup.log"
  [ "$spool" -gt "$max_spool" ] && max_spool=$spool
  [ "$lag" -gt "$max_lag" ] && max_lag=$lag
  if [ "$notactive" != 0 ]; then
    q -c "SELECT heap_table_oid::regclass, sync_state, error_message FROM lake_sync.sync_tables WHERE sync_state <> 'ACTIVE'" >&2
    die "$notactive tables left ACTIVE during the catch-up"
  fi
  [ "$m" = 1 ] && [ "$spool" = 0 ] && [ "$caught" = t ] && break
  older_than "$t1" "$TIMEOUT" && die "not caught up after $TIMEOUT s (see $WORK/catchup.log)"
  sleep 0.5
done
t_catch=$(since "$t1")
t_total=$(since "$t0")
echo "catch-up: ${t_catch}s after the last write (${t_total}s from the first write), max spool rows $max_spool, max sync_lag_seconds $max_lag, $polls polls"

# ---- heap = mirror for every table ---------------------------------------
q -c "
CREATE FUNCTION cap_check(lo int, hi int, OUT bad int, OUT heap_rows bigint, OUT mirror_rows bigint)
LANGUAGE plpgsql SET lake_sync.auto_routing_enabled = off AS \$f\$
DECLARE i int; hc bigint; hs bigint; mc bigint; ms bigint;
BEGIN
  bad := 0; heap_rows := 0; mirror_rows := 0;
  FOR i IN lo..hi LOOP
    EXECUTE format('SELECT count(*), coalesce(sum(v), 0) FROM %I', 'cap_' || i) INTO hc, hs;
    EXECUTE format('SELECT count(*), coalesce(sum(v), 0) FROM %I', 'cap_' || i || '_duckdb_sync') INTO mc, ms;
    IF hc <> mc OR hs <> ms THEN
      bad := bad + 1;
      RAISE WARNING 'cap_%: heap % rows sum %, mirror % rows sum %', i, hc, hs, mc, ms;
    END IF;
    heap_rows := heap_rows + hc; mirror_rows := mirror_rows + mc;
  END LOOP;
END \$f\$" || die "cannot create cap_check"
bad=0; hrows=0; mrows=0
for ((s = 1; s <= N; s += GROUP)); do
  e=$((s + GROUP - 1)); [ "$e" -gt "$N" ] && e=$N
  read -r b h m <<<"$(q -F' ' -c "SELECT * FROM cap_check($s, $e)")"
  [ -n "${m:-}" ] || die "cap_check($s, $e) failed"
  bad=$((bad + b)); hrows=$((hrows + h)); mrows=$((mrows + m))
done
expect_min=$((N * (ROWS - ROWS / 10)))
[ "$bad" = 0 ] || die "$bad tables differ between heap and mirror"
[ "$hrows" -ge "$expect_min" ] || die "heap has $hrows rows, expected at least $expect_min"
echo "heap = mirror: $N tables, $hrows rows on each side"

# ---- after the bulk load -------------------------------------------------
lat_samples "after the bulk load," 2000000
sleep 5
idle_lag=$(q -c "SELECT max(sync_lag_seconds) FROM lake_sync.sync_status")
echo "max sync_lag_seconds after 5 s idle: $idle_lag"

echo "capacity_sync_tables: PASS N=$N rows/table=$ROWS changes=$changes create_sync=${t_create}s catch_up=${t_catch}s max_spool=$max_spool max_lag=$max_lag"

# ---- cleanup -------------------------------------------------------------
if [ "${KEEP:-0}" != 1 ]; then
  $PSQL -d postgres -q -c "DROP DATABASE $DB WITH (FORCE)" || echo "warning: cannot drop database $DB" >&2
  left=$($PSQL -d postgres -qAt -c "SELECT count(*) FROM pg_replication_slots WHERE database = '$DB'")
  [ "$left" = 0 ] || echo "warning: $left replication slots of $DB are left" >&2
  rm -rf "$WORK"
fi
