-- pg_lake_sync 1.13 -> 1.14
--   * tables without a primary key: synced with REPLICA IDENTITY FULL, rows are
--     matched on all columns (duplicate rows are kept as copies)
--   * the key of a synced table follows its replica identity (identity index
--     when one is set, primary key otherwise), like pgoutput's old-key tuple
--   * create_sync sets REPLICA IDENTITY as needed
--   * create_sync / reset_sync import under a SHARE lock and record the WAL
--     insert position taken under that lock as last_sync_lsn, so a change is
--     either in the import or applied from the slot, never both
--   * maintenance tasks (create / reset / force) forward the NOTICE / INFO /
--     WARNING messages of the task worker to the caller (C side only)
--   * rebuild_sync_tables invalidates the mirrors and returns at once, as the
--     DuckDB doc describes: each table goes to INITIALIZING, is queued in
--     lake_sync.pending_resets and the sync worker is woken; the worker then
--     rebuilds it with the reset task. force_sync runs a still-queued rebuild
--     of its table first, so "rebuild, then force_sync" ends consistent.
\echo Use "ALTER EXTENSION pg_lake_sync UPDATE TO '1.14'" to load this file. \quit

-- internal: key columns of the heap table (replica identity index, else PK);
-- NULL means rows are identified by all columns (REPLICA IDENTITY FULL)
CREATE OR REPLACE FUNCTION lake_sync.key_columns(regclass)
 RETURNS text[]
 LANGUAGE sql STABLE
AS $$
    SELECT array_agg(a.attname::text ORDER BY k.ord)
    FROM pg_class c
    JOIN LATERAL (SELECT x.indkey FROM pg_index x
                  WHERE x.indrelid = c.oid AND x.indisvalid
                  AND CASE WHEN c.relreplident = 'i' THEN x.indisreplident
                           ELSE x.indisprimary END
                  ORDER BY x.indexrelid LIMIT 1) i ON true
    CROSS JOIN LATERAL unnest(i.indkey) WITH ORDINALITY AS k(attnum, ord)
    JOIN pg_attribute a ON a.attrelid = c.oid AND a.attnum = k.attnum
    WHERE c.oid = $1
$$;

-- internal: make sure pgoutput sends what the apply step needs to find the
-- old row of an UPDATE / DELETE. Returns the identity it set, or NULL.
CREATE FUNCTION lake_sync.ensure_replica_identity(heap regclass)
RETURNS text LANGUAGE plpgsql AS $f$
DECLARE
    v_ident "char"; v_pk bool; v_idx bool; v_new text; r record;
BEGIN
    SELECT relreplident INTO v_ident FROM pg_class WHERE oid = heap;
    v_pk := EXISTS (SELECT 1 FROM pg_index WHERE indrelid = heap AND indisprimary AND indisvalid);
    v_idx := EXISTS (SELECT 1 FROM pg_index WHERE indrelid = heap AND indisreplident AND indisvalid);
    IF v_ident = 'f' OR (v_ident = 'd' AND v_pk) OR (v_ident = 'i' AND v_idx) THEN
        RETURN NULL;
    END IF;
    v_new := CASE WHEN v_ident = 'n' AND v_pk THEN 'DEFAULT' ELSE 'FULL' END;
    -- a partitioned table publishes its leaf partitions' changes with their
    -- own replica identity, so set it on every table of the tree
    FOR r IN SELECT t.relid FROM pg_partition_tree(heap) t
             JOIN pg_class c ON c.oid = t.relid
             WHERE c.relkind IN ('r','p')
             UNION SELECT heap::oid
    LOOP
        EXECUTE format('ALTER TABLE %s REPLICA IDENTITY %s', r.relid::regclass, v_new);
    END LOOP;
    RAISE NOTICE 'set REPLICA IDENTITY % on table %', v_new, heap;
    RETURN v_new;
END;
$f$;

CREATE OR REPLACE PROCEDURE lake_sync.create_sync_proc(IN heap regclass, IN mirror_storage text DEFAULT 'duckdb')
LANGUAGE plpgsql AS $p$
DECLARE
    v_schema text; v_name text; v_mirror text; v_mirror_oid oid; v_existing regclass;
    v_slot text; v_pub text; v_lsn pg_lsn; v_persist "char"; v_ispart bool; v_kind "char";
BEGIN
    IF lower(mirror_storage) NOT IN ('duckdb','iceberg') THEN
        RAISE EXCEPTION 'unknown mirror storage %, expected duckdb or iceberg', mirror_storage;
    END IF;
    SELECT c.relpersistence, c.relispartition, c.relkind, n.nspname, c.relname
      INTO v_persist, v_ispart, v_kind, v_schema, v_name
    FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace WHERE c.oid = heap;
    v_mirror := v_name || '_duckdb_sync';

    -- already synced: still an error (explicit duplicate create_sync)
    IF EXISTS (SELECT 1 FROM lake_sync.sync_tables WHERE heap_table_oid = heap) THEN
        RAISE EXCEPTION 'mirror table %.% already exists', v_schema, v_mirror;
    END IF;
    v_existing := to_regclass(format('%I.%I', v_schema, v_mirror));
    IF v_existing IS NOT NULL THEN
        IF EXISTS (SELECT 1 FROM lake_sync.sync_tables WHERE mirror_table_oid = v_existing::oid) THEN
            RAISE EXCEPTION 'mirror table %.% already exists and belongs to another synced table', v_schema, v_mirror;
        END IF;
        -- orphan left by an older drop_sync or a crashed create: replace it
        RAISE NOTICE 'dropping orphan mirror table %.%', v_schema, v_mirror;
        PERFORM lake_sync.drop_mirror_rel(v_existing::oid);
    END IF;

    IF v_persist = 't' THEN RAISE EXCEPTION 'temporary table % cannot be synced', heap; END IF;
    IF v_persist = 'u' THEN RAISE EXCEPTION 'unlogged table % cannot be synced (changes are not WAL-logged)', heap; END IF;
    IF v_ispart THEN RAISE EXCEPTION 'partition % cannot be synced directly; create sync on the partitioned parent table', heap; END IF;
    IF current_setting('wal_level') <> 'logical' THEN
        RAISE EXCEPTION 'wal_level must be logical (restart required)';
    END IF;

    -- tables without a key are synced by full row; pgoutput must then send
    -- the whole old row (REPLICA IDENTITY FULL)
    PERFORM lake_sync.ensure_replica_identity(heap);
    COMMIT;

    v_slot := 'lake_sync_' || heap::oid;
    v_pub  := 'lake_sync_pub_' || heap::oid;

    EXECUTE format('CREATE PUBLICATION %I FOR TABLE %s', v_pub, heap);
    INSERT INTO lake_sync.sync_tables
        (heap_table_oid, mirror_table_oid, mirror_storage_type, sync_state, replication_slot_name, publication_name)
    VALUES (heap, 0, lower(mirror_storage), 'INITIALIZING', v_slot, v_pub);
    COMMIT;

    PERFORM pg_create_logical_replication_slot(v_slot, 'pgoutput');
    COMMIT;

    -- no writer of the heap is in progress once the SHARE lock is granted:
    -- everything committed so far is in the import and below v_lsn, and
    -- everything committed after the import is above it
    EXECUTE format('LOCK TABLE %s IN SHARE MODE', heap);
    v_lsn := pg_current_wal_insert_lsn();

    EXECUTE format('CREATE TABLE %I.%I (LIKE %s) USING iceberg', v_schema, v_mirror, heap);
    v_mirror_oid := format('%I.%I', v_schema, v_mirror)::regclass::oid;
    EXECUTE format('INSERT INTO %I.%I SELECT * FROM %s', v_schema, v_mirror, heap);

    UPDATE lake_sync.sync_tables
    SET mirror_table_oid = v_mirror_oid, sync_state = 'ACTIVE',
        last_sync_lsn = v_lsn, last_sync_time = now()
    WHERE heap_table_oid = heap;

    PERFORM lake_sync.sync_acl(heap);
    COMMIT;
END;
$p$;

CREATE OR REPLACE PROCEDURE lake_sync.reset_sync_proc(IN heap regclass)
LANGUAGE plpgsql AS $p$
DECLARE
    r lake_sync.sync_tables%ROWTYPE; v_lsn pg_lsn; v_mirror text;
BEGIN
    SELECT * INTO r FROM lake_sync.sync_tables WHERE heap_table_oid = heap;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'table % is not synced', heap;
    END IF;
    PERFORM pg_advisory_lock(lake_sync.table_lock_key(heap));   -- worker stays off the table until the end
    COMMIT;
    PERFORM lake_sync.drop_slot_retry(r.replication_slot_name, true);
    PERFORM pg_create_logical_replication_slot(r.replication_slot_name, 'pgoutput');
    COMMIT;
    -- same import point as create_sync_proc: under a SHARE lock
    EXECUTE format('LOCK TABLE %s IN SHARE MODE', heap);
    v_lsn := pg_current_wal_insert_lsn();
    UPDATE lake_sync.sync_tables SET sync_state = 'INITIALIZING' WHERE heap_table_oid = heap;
    v_mirror := r.mirror_table_oid::regclass::text;
    EXECUTE format('DELETE FROM %s', v_mirror);
    EXECUTE format('INSERT INTO %s SELECT * FROM %s', v_mirror, heap);
    UPDATE lake_sync.sync_tables
    SET sync_state = 'ACTIVE', last_sync_lsn = v_lsn, last_sync_time = now(), error_message = NULL
    WHERE heap_table_oid = heap;
    -- a rebuild queued by rebuild_sync_tables is done by this reset
    DELETE FROM lake_sync.pending_resets WHERE heap_table_oid = heap;
    COMMIT;
    PERFORM pg_advisory_unlock(lake_sync.table_lock_key(heap));
    RAISE NOTICE 'Sync reset completed for table with OID %', heap::oid;
END;
$p$;

-- Mirrors invalidated by rebuild_sync_tables, rebuilt by the sync worker.
CREATE TABLE lake_sync.pending_resets (
    heap_table_oid oid PRIMARY KEY,
    userid         oid NOT NULL,
    queued_at      timestamptz NOT NULL DEFAULT now()
);
GRANT SELECT ON lake_sync.pending_resets TO PUBLIC;

-- internal: wake this database's sync worker; false when none is running
CREATE FUNCTION lake_sync.wake_worker()
 RETURNS boolean
 LANGUAGE c
AS 'MODULE_PATHNAME', 'pg_lake_sync_wake_worker';

-- Same signature and result columns as 1.7, so CREATE OR REPLACE keeps grants.
-- Asynchronous since 1.14: rows_imported is 0 and status says the mirror was
-- invalidated; the sync worker rebuilds it (watch sync_state go
-- INITIALIZING -> ACTIVE, or call force_sync to wait for one table).
-- The queue entries and the state change commit with the caller's transaction;
-- a worker woken before that commit picks them up on its next poll.
CREATE OR REPLACE FUNCTION lake_sync.rebuild_sync_tables(storage text DEFAULT 'all')
RETURNS TABLE(schema_name text, heap_table text, mirror_table text, mirror_type text, rows_imported bigint, status text)
LANGUAGE plpgsql AS $f$
DECLARE
    v_type text; r record; v_label text; v_woke bool; v_user oid;
    n_ok int := 0; n_skip int := 0; n_fail int := 0;
BEGIN
    v_type := CASE lower(storage)
                WHEN 'all' THEN NULL
                WHEN 'iceberg' THEN 'iceberg'
                WHEN 'duckdb' THEN 'duckdb'
                ELSE 'bad' END;
    IF v_type = 'bad' THEN
        RAISE EXCEPTION 'unknown mirror storage type %, expected duckdb, iceberg or all', storage;
    END IF;
    SELECT oid INTO v_user FROM pg_roles WHERE rolname = current_user;

    FOR r IN SELECT s.heap_table_oid, s.sync_state, s.mirror_storage_type,
                    n.nspname, c.relname, mc.relname AS mirror_name,
                    EXISTS (SELECT 1 FROM lake_sync.pending_resets p
                            WHERE p.heap_table_oid = s.heap_table_oid) AS queued
             FROM lake_sync.sync_tables s
             JOIN pg_class c ON c.oid = s.heap_table_oid
             JOIN pg_namespace n ON n.oid = c.relnamespace
             LEFT JOIN pg_class mc ON mc.oid = s.mirror_table_oid
             WHERE v_type IS NULL OR s.mirror_storage_type = v_type
             ORDER BY n.nspname, c.relname
    LOOP
        schema_name := r.nspname; heap_table := r.relname; mirror_type := r.mirror_storage_type;
        mirror_table := r.mirror_name; rows_imported := 0;
        v_label := CASE r.mirror_storage_type WHEN 'iceberg' THEN 'Iceberg' ELSE 'DuckDB' END;

        IF r.sync_state NOT IN ('ACTIVE','ERROR') AND NOT r.queued THEN
            status := 'skipped: state ' || r.sync_state;
            n_skip := n_skip + 1;
            RAISE NOTICE 'pg_lake_sync: skipping % mirror for %.% (state %)',
                v_label, r.nspname, r.relname, r.sync_state;
        ELSE
            RAISE NOTICE 'pg_lake_sync: invalidating % mirror for %.%', v_label, r.nspname, r.relname;
            BEGIN
                UPDATE lake_sync.sync_tables SET sync_state = 'INITIALIZING', error_message = NULL
                 WHERE heap_table_oid = r.heap_table_oid;
                INSERT INTO lake_sync.pending_resets (heap_table_oid, userid)
                VALUES (r.heap_table_oid, v_user)
                ON CONFLICT (heap_table_oid) DO NOTHING;
                v_woke := lake_sync.wake_worker();
                status := CASE WHEN v_woke THEN 'ok: invalidated, bgworker signaled'
                               ELSE 'ok: invalidated, bgworker not running' END;
                n_ok := n_ok + 1;
                RAISE NOTICE 'pg_lake_sync: % mirror invalidated for %.%, %', v_label, r.nspname, r.relname,
                    CASE WHEN v_woke THEN 'bgworker signaled'
                         ELSE 'bgworker not running (rebuild stays queued)' END;
            EXCEPTION WHEN OTHERS THEN
                status := 'error: ' || SQLERRM;
                n_fail := n_fail + 1;
                RAISE NOTICE 'pg_lake_sync: invalidating % mirror for %.% failed: %',
                    v_label, r.nspname, r.relname, SQLERRM;
            END;
        END IF;
        RETURN NEXT;
    END LOOP;
    RAISE NOTICE 'pg_lake_sync: invalidate complete: % invalidated, % skipped, % failed', n_ok, n_skip, n_fail;
END;
$f$;

-- Same signature and return type as 1.13. A rebuild of this table that
-- rebuild_sync_tables queued and the worker has not run yet is run first, so
-- true still means the mirror holds every change committed before the call.
-- Both tasks only read in this transaction, so two run_task calls are fine.
CREATE OR REPLACE FUNCTION lake_sync.force_sync(heap regclass, max_rounds int DEFAULT 1000)
RETURNS boolean LANGUAGE plpgsql AS $f$
BEGIN
    IF max_rounds IS NULL OR max_rounds < 1 THEN
        RAISE EXCEPTION 'max_rounds must be greater than zero';
    END IF;
    IF EXISTS (SELECT 1 FROM lake_sync.pending_resets WHERE heap_table_oid = heap) THEN
        PERFORM lake_sync.run_task('reset', heap);
    END IF;
    PERFORM lake_sync.run_task('force', heap, max_rounds::text);
    RETURN true;
END;
$f$;
