-- pg_lake_sync 1.14 -> 1.15: shared replication slot pool
--
--   * Synced tables share one logical replication slot and one publication per
--     database: sync_pool_slot_<database oid>_0 / sync_pool_pub_<database oid>_0
--     (publish_via_partition_root, so a partitioned table's changes carry the
--     parent's relation id). The number of slots no longer grows with the
--     number of synced tables.
--   * The sync worker reads the shared slot once per round and applies each
--     member table in its own transaction. Changes of a member that cannot be
--     applied this round (PAUSED, ERROR, INITIALIZING, or owned by a running
--     force_sync / reset_sync) are kept in lake_sync.change_spool and applied
--     first once the table is applied again (resume_sync, reset_sync, ...).
--     The shared slot is advanced only after every change of a round is either
--     in a mirror or in the spool.
--   * Every table keeps its own progress in sync_tables.last_sync_lsn: a
--     transaction is applied to a table only when its commit record starts at
--     or above it, so a replayed round is idempotent.
--   * reset_sync of a pool table recopies that table only; the shared slot is
--     not advanced. reset_sync of a table synced before 1.15 (own slot and
--     publication) moves it into the pool. Such tables keep working as before
--     until then.
--   * drop_sync / DROP TABLE take the table out of the shared publication and
--     never drop the shared slot; DROP EXTENSION drops it.
\echo Use "ALTER EXTENSION pg_lake_sync UPDATE TO '1.15'" to load this file. \quit

CREATE TABLE lake_sync.slot_pool (
    slot_name        text PRIMARY KEY,
    publication_name text NOT NULL UNIQUE,
    consumed_lsn     pg_lsn,          -- end of the last round recorded (applied or spooled)
    created_at       timestamptz NOT NULL DEFAULT now()
);
GRANT SELECT ON lake_sync.slot_pool TO PUBLIC;

-- pgoutput messages of pool members that were not applied when read from the
-- shared slot, in slot order (seq)
CREATE TABLE lake_sync.change_spool (
    heap_table_oid oid NOT NULL,
    seq            bigint GENERATED ALWAYS AS IDENTITY,
    lsn            pg_lsn NOT NULL,
    data           bytea NOT NULL,
    PRIMARY KEY (heap_table_oid, seq)
);

-- transactions of the table whose commit starts below this are in the spool
ALTER TABLE lake_sync.sync_tables ADD COLUMN spool_lsn pg_lsn;

-- key shared with the worker (src/pg_lake_sync.c, LAKE_SYNC_POOL_LOCK_CLASS = 0x4C4B535A)
CREATE FUNCTION lake_sync.pool_lock_key()
RETURNS bigint LANGUAGE sql IMMUTABLE AS $f$
    SELECT 1280004954::bigint << 32
$f$;

-- names of this database's shared slot and publication
CREATE FUNCTION lake_sync.pool_names(OUT slot_name text, OUT publication_name text)
LANGUAGE sql STABLE AS $f$
    SELECT 'sync_pool_slot_' || d.oid || '_0', 'sync_pool_pub_' || d.oid || '_0'
    FROM pg_database d WHERE d.datname = current_database()
$f$;

CREATE FUNCTION lake_sync.is_pool_slot(slot text)
RETURNS boolean LANGUAGE sql STABLE AS $f$
    SELECT EXISTS (SELECT 1 FROM lake_sync.slot_pool p WHERE p.slot_name = slot)
$f$;

CREATE FUNCTION lake_sync.publication_has_table(pub text, rel oid)
RETURNS boolean LANGUAGE sql STABLE AS $f$
    SELECT EXISTS (SELECT 1 FROM pg_publication_rel pr
                   JOIN pg_publication p ON p.oid = pr.prpubid
                   WHERE p.pubname = pub AND pr.prrelid = rel)
$f$;

-- internal: create the shared publication and its slot_pool row if missing.
-- Writes, so the slot is created by pool_ensure_slot after a COMMIT.
CREATE FUNCTION lake_sync.pool_prepare()
RETURNS text LANGUAGE plpgsql AS $f$
DECLARE
    n record;
BEGIN
    PERFORM pg_advisory_xact_lock(lake_sync.pool_lock_key());
    SELECT * INTO n FROM lake_sync.pool_names();
    IF NOT EXISTS (SELECT 1 FROM pg_publication WHERE pubname = n.publication_name) THEN
        EXECUTE format('CREATE PUBLICATION %I WITH (publish_via_partition_root = true)',
                       n.publication_name);
    END IF;
    INSERT INTO lake_sync.slot_pool (slot_name, publication_name)
    VALUES (n.slot_name, n.publication_name)
    ON CONFLICT DO NOTHING;
    RETURN n.slot_name;
END;
$f$;

-- internal: create the shared slot if missing. A logical slot can only be
-- created in a transaction that has not written yet.
CREATE FUNCTION lake_sync.pool_ensure_slot()
RETURNS void LANGUAGE plpgsql AS $f$
DECLARE
    v_slot text;
BEGIN
    PERFORM pg_advisory_xact_lock(lake_sync.pool_lock_key());
    SELECT slot_name INTO v_slot FROM lake_sync.pool_names();
    IF NOT EXISTS (SELECT 1 FROM pg_replication_slots WHERE slot_name = v_slot) THEN
        PERFORM pg_create_logical_replication_slot(v_slot, 'pgoutput');
    END IF;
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

    IF EXISTS (SELECT 1 FROM lake_sync.sync_tables WHERE heap_table_oid = heap) THEN
        RAISE EXCEPTION 'mirror table %.% already exists', v_schema, v_mirror;
    END IF;
    v_existing := to_regclass(format('%I.%I', v_schema, v_mirror));
    IF v_existing IS NOT NULL THEN
        IF EXISTS (SELECT 1 FROM lake_sync.sync_tables WHERE mirror_table_oid = v_existing::oid) THEN
            RAISE EXCEPTION 'mirror table %.% already exists and belongs to another synced table', v_schema, v_mirror;
        END IF;
        RAISE NOTICE 'dropping orphan mirror table %.%', v_schema, v_mirror;
        PERFORM lake_sync.drop_mirror_rel(v_existing::oid);
    END IF;

    IF v_persist = 't' THEN RAISE EXCEPTION 'temporary table % cannot be synced', heap; END IF;
    IF v_persist = 'u' THEN RAISE EXCEPTION 'unlogged table % cannot be synced (changes are not WAL-logged)', heap; END IF;
    IF v_ispart THEN RAISE EXCEPTION 'partition % cannot be synced directly; create sync on the partitioned parent table', heap; END IF;
    IF current_setting('wal_level') <> 'logical' THEN
        RAISE EXCEPTION 'wal_level must be logical (restart required)';
    END IF;

    PERFORM lake_sync.ensure_replica_identity(heap);
    COMMIT;

    -- the first synced table of the database creates the shared slot
    PERFORM lake_sync.pool_prepare();
    COMMIT;
    PERFORM lake_sync.pool_ensure_slot();
    COMMIT;
    SELECT slot_name, publication_name INTO v_slot, v_pub FROM lake_sync.pool_names();

    -- From this commit on the table's changes reach the shared slot. While the
    -- row is INITIALIZING the worker keeps them in the spool; those that the
    -- import below already holds are skipped (below last_sync_lsn).
    IF NOT lake_sync.publication_has_table(v_pub, heap) THEN
        EXECUTE format('ALTER PUBLICATION %I ADD TABLE %s', v_pub, heap);
    END IF;
    INSERT INTO lake_sync.sync_tables
        (heap_table_oid, mirror_table_oid, mirror_storage_type, sync_state, replication_slot_name, publication_name)
    VALUES (heap, 0, lower(mirror_storage), 'INITIALIZING', v_slot, v_pub);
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
    RAISE NOTICE 'table % added to shared replication slot % and publication %', heap, v_slot, v_pub;
END;
$p$;

CREATE OR REPLACE PROCEDURE lake_sync.reset_sync_proc(IN heap regclass)
LANGUAGE plpgsql AS $p$
DECLARE
    r lake_sync.sync_tables%ROWTYPE; v_lsn pg_lsn; v_mirror text;
    v_slot text; v_pub text; v_legacy bool;
BEGIN
    SELECT * INTO r FROM lake_sync.sync_tables WHERE heap_table_oid = heap;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'table % is not synced', heap;
    END IF;
    PERFORM pg_advisory_lock(lake_sync.table_lock_key(heap));   -- worker stays off the table until the end
    v_legacy := NOT lake_sync.is_pool_slot(r.replication_slot_name);
    COMMIT;

    IF v_legacy THEN
        -- synced before 1.15 with its own slot and publication: move it into the pool
        PERFORM lake_sync.pool_prepare();
        COMMIT;
        PERFORM lake_sync.pool_ensure_slot();
        COMMIT;
        SELECT slot_name, publication_name INTO v_slot, v_pub FROM lake_sync.pool_names();
        IF NOT lake_sync.publication_has_table(v_pub, heap) THEN
            EXECUTE format('ALTER PUBLICATION %I ADD TABLE %s', v_pub, heap);
        END IF;
        UPDATE lake_sync.sync_tables
        SET replication_slot_name = v_slot, publication_name = v_pub,
            sync_state = 'INITIALIZING', spool_lsn = NULL
        WHERE heap_table_oid = heap;
        EXECUTE format('DROP PUBLICATION IF EXISTS %I', r.publication_name);
        COMMIT;
        PERFORM lake_sync.drop_slot_retry(r.replication_slot_name, true);
        COMMIT;
    END IF;

    -- same import point as create_sync_proc: under a SHARE lock
    EXECUTE format('LOCK TABLE %s IN SHARE MODE', heap);
    v_lsn := pg_current_wal_insert_lsn();
    UPDATE lake_sync.sync_tables SET sync_state = 'INITIALIZING' WHERE heap_table_oid = heap;
    v_mirror := r.mirror_table_oid::regclass::text;
    EXECUTE format('DELETE FROM %s', v_mirror);
    EXECUTE format('INSERT INTO %s SELECT * FROM %s', v_mirror, heap);
    -- spooled changes are below v_lsn, the import holds them
    DELETE FROM lake_sync.change_spool WHERE heap_table_oid = heap;
    UPDATE lake_sync.sync_tables
    SET sync_state = 'ACTIVE', last_sync_lsn = v_lsn, last_sync_time = now(),
        error_message = NULL, spool_lsn = NULL
    WHERE heap_table_oid = heap;
    DELETE FROM lake_sync.pending_resets WHERE heap_table_oid = heap;
    COMMIT;
    PERFORM pg_advisory_unlock(lake_sync.table_lock_key(heap));
    IF v_legacy THEN
        RAISE NOTICE 'table % moved to shared replication slot %; replication slot % dropped',
            heap, v_slot, r.replication_slot_name;
    ELSE
        RAISE NOTICE 'Shared replication slot % is not advanced by single-table reset_sync',
            r.replication_slot_name;
    END IF;
    RAISE NOTICE 'Sync reset completed for table with OID %', heap::oid;
END;
$p$;

CREATE OR REPLACE FUNCTION lake_sync.drop_sync(heap regclass)
 RETURNS void
 LANGUAGE plpgsql
AS $$
DECLARE
    r lake_sync.sync_tables%ROWTYPE;
    v_pool bool;
BEGIN
    SELECT * INTO r FROM lake_sync.sync_tables WHERE heap_table_oid = heap;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'table % is not synced', heap;
    END IF;
    PERFORM pg_advisory_xact_lock(lake_sync.table_lock_key(heap));   -- wait for a running worker poll
    v_pool := lake_sync.is_pool_slot(r.replication_slot_name);
    IF v_pool THEN
        -- the shared slot and publication stay for the other tables
        IF lake_sync.publication_has_table(r.publication_name, heap) THEN
            EXECUTE format('ALTER PUBLICATION %I DROP TABLE %s', r.publication_name, heap);
        END IF;
    ELSE
        EXECUTE format('DROP PUBLICATION IF EXISTS %I', r.publication_name);
    END IF;
    IF r.mirror_table_oid IS NOT NULL AND r.mirror_table_oid <> 0 THEN
        PERFORM lake_sync.drop_mirror_rel(r.mirror_table_oid);
    END IF;
    DELETE FROM lake_sync.sync_tables WHERE heap_table_oid = heap;
    DELETE FROM lake_sync.pending_creates WHERE heap_table_oid = heap;
    DELETE FROM lake_sync.pending_resets WHERE heap_table_oid = heap;
    DELETE FROM lake_sync.change_spool WHERE heap_table_oid = heap;
    -- last: slot drop is not transactional; an error here rolls the rest back
    IF NOT v_pool THEN
        PERFORM lake_sync.drop_slot_retry(r.replication_slot_name, true);
    END IF;
END;
$$;

CREATE OR REPLACE FUNCTION lake_sync.on_sql_drop()
RETURNS event_trigger LANGUAGE plpgsql AS $f$
DECLARE
    o record;
    r lake_sync.sync_tables%ROWTYPE;
    v_pool bool;
BEGIN
    FOR o IN SELECT objid FROM pg_event_trigger_dropped_objects()
             WHERE classid = 'pg_class'::regclass AND objsubid = 0
               AND object_type IN ('table', 'partitioned table')
    LOOP
        DELETE FROM lake_sync.pending_creates WHERE heap_table_oid = o.objid;
        DELETE FROM lake_sync.change_spool WHERE heap_table_oid = o.objid;
        SELECT * INTO r FROM lake_sync.sync_tables WHERE heap_table_oid = o.objid;
        CONTINUE WHEN NOT FOUND;

        -- oid key computed inline: the regclass no longer resolves after the drop
        PERFORM pg_advisory_xact_lock((1280004953::bigint << 32) | o.objid::bigint);
        -- DROP TABLE already took the table out of the shared publication
        v_pool := lake_sync.is_pool_slot(r.replication_slot_name);
        IF NOT v_pool THEN
            EXECUTE format('DROP PUBLICATION IF EXISTS %I', r.publication_name);
        END IF;
        IF r.mirror_table_oid IS NOT NULL AND r.mirror_table_oid <> 0 THEN
            PERFORM lake_sync.drop_mirror_rel(r.mirror_table_oid);
        END IF;
        DELETE FROM lake_sync.sync_tables WHERE heap_table_oid = o.objid;
        -- never block the user's DROP TABLE on a busy slot
        IF NOT v_pool THEN
            PERFORM lake_sync.drop_slot_retry(r.replication_slot_name, false);
        END IF;
    END LOOP;
END;
$f$;
