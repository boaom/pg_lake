/*
 * pg_lake_sync.c
 *
 * M1: apply logical changes of a heap table to its pg_lake Iceberg mirror,
 * plus the base worker that drives it.
 *
 * Approach: pull pgoutput messages through the SQL-level interface
 *   pg_logical_slot_get_binary_changes(slot, NULL, max, 'proto_version','1',
 *                                      'publication_names', pub)
 * and replay I/U/D on the mirror with SPI. The mirror is a normal pg_lake
 * Iceberg table, so pg_lake writes the Parquet / delete files.
 *
 * NOTE: written against PG 17 headers, not compiled yet (no dev headers in
 * the authoring sandbox). Expect small build fixes on first compile.
 */
#include "postgres.h"
#include <stdio.h>
#include "fmgr.h"
#include "funcapi.h"
#include "miscadmin.h"
#include "access/xact.h"
#include "catalog/pg_type.h"
#include "executor/spi.h"
#include "lib/stringinfo.h"
#include "utils/builtins.h"
#include "utils/lsyscache.h"
#include "utils/guc.h"
#include "utils/snapmgr.h"
#include "utils/pg_lsn.h"
#include "pgstat.h"
#include "postmaster/bgworker.h"
#include "storage/latch.h"

#include "pg_extension_base/base_workers.h"

PG_MODULE_MAGIC;

PG_FUNCTION_INFO_V1(pg_lake_sync_apply_changes);
PG_FUNCTION_INFO_V1(pg_lake_sync_apply_changes_ex);
PG_FUNCTION_INFO_V1(pg_lake_sync_main_worker);
PG_FUNCTION_INFO_V1(pg_lake_sync_advance_slot);

static int	SyncPollIntervalMs = 1000;
static int	SyncBatchSize = 10000;

void		_PG_init(void);
extern void lake_sync_router_init(void);
extern void lake_sync_ddl_init(void);
extern void lake_sync_process_pending_creates(void);

void
_PG_init(void)
{
	lake_sync_router_init();
	lake_sync_ddl_init();

	DefineCustomIntVariable("lake_sync.poll_interval_ms",
							"Apply worker polling interval.",
							NULL, &SyncPollIntervalMs, 1000, 50, 600000,
							PGC_SIGHUP, 0, NULL, NULL, NULL);
	DefineCustomIntVariable("lake_sync.batch_size",
							"Max logical change messages applied per round.",
							NULL, &SyncBatchSize, 10000, 1, 1000000,
							PGC_SIGHUP, 0, NULL, NULL, NULL);
}

/* ---- pgoutput message parsing helpers --------------------------------- */

typedef struct Cursor
{
	const char *p;
	const char *end;
} Cursor;

static uint8
get_u8(Cursor *c)
{
	if (c->p + 1 > c->end)
		elog(ERROR, "lake_sync: truncated pgoutput message");
	return (uint8) *c->p++;
}

static uint16
get_u16(Cursor *c)
{
	uint16		v;

	if (c->p + 2 > c->end)
		elog(ERROR, "lake_sync: truncated pgoutput message");
	memcpy(&v, c->p, 2);
	c->p += 2;
	return pg_ntoh16(v);
}

static uint32
get_u32(Cursor *c)
{
	uint32		v;

	if (c->p + 4 > c->end)
		elog(ERROR, "lake_sync: truncated pgoutput message");
	memcpy(&v, c->p, 4);
	c->p += 4;
	return pg_ntoh32(v);
}

static const char *
get_cstr(Cursor *c)
{
	const char *s = c->p;

	while (c->p < c->end && *c->p)
		c->p++;
	if (c->p >= c->end)
		elog(ERROR, "lake_sync: unterminated string in pgoutput message");
	c->p++;
	return s;
}

/*
 * One decoded tuple: per column kind 'n' (null), 'u' (unchanged toast),
 * 't' (text value).
 */
typedef struct DecodedTuple
{
	int			natts;
	char	   *kind;
	char	  **val;
} DecodedTuple;

static DecodedTuple *
read_tuple(Cursor *c)
{
	DecodedTuple *t = palloc0(sizeof(DecodedTuple));

	t->natts = get_u16(c);
	t->kind = palloc(t->natts);
	t->val = palloc0(sizeof(char *) * t->natts);

	for (int i = 0; i < t->natts; i++)
	{
		t->kind[i] = (char) get_u8(c);
		if (t->kind[i] == 't')
		{
			uint32		len = get_u32(c);

			if (c->p + len > c->end)
				elog(ERROR, "lake_sync: truncated tuple data");
			t->val[i] = pnstrdup(c->p, len);
			c->p += len;
		}
		else if (t->kind[i] != 'n' && t->kind[i] != 'u')
			elog(ERROR, "lake_sync: unsupported tuple column kind '%c' (binary mode?)",
				 t->kind[i]);
	}
	return t;
}

/* ---- relation cache for the table being applied ------------------------ */

typedef struct RelInfo
{
	char	   *mirrorQualName;	/* quoted schema.mirror */
	int			natts;
	char	  **attNames;		/* heap column names, in attnum order */
	Oid		   *attTypes;
	bool	   *isKey;
	int			nkeys;
} RelInfo;

static RelInfo *
load_relinfo(Oid heapOid, Oid mirrorOid)
{
	RelInfo    *ri = palloc0(sizeof(RelInfo));
	StringInfoData q;
	int			rc;

	{
		/* the mirror may have been dropped; fail this table instead of crashing the worker */
		char	   *mirrorName = get_rel_name(mirrorOid);
		char	   *mirrorNsp = mirrorName ? get_namespace_name(get_rel_namespace(mirrorOid)) : NULL;

		if (mirrorName == NULL || mirrorNsp == NULL)
			ereport(ERROR,
					(errmsg("lake_sync: mirror table %u for heap %u does not exist",
							mirrorOid, heapOid)));
		ri->mirrorQualName = psprintf("%s.%s",
									  quote_identifier(mirrorNsp),
									  quote_identifier(mirrorName));
	}

	initStringInfo(&q);
	appendStringInfo(&q,
					 "SELECT a.attname::text, a.atttypid::int4, "
					 "       COALESCE(a.attnum = ANY (i.indkey::int2[]), false) "
					 "FROM pg_attribute a "
					 "LEFT JOIN pg_index i ON i.indrelid = a.attrelid AND i.indisprimary "
					 "WHERE a.attrelid = %u AND a.attnum > 0 AND NOT a.attisdropped "
					 "ORDER BY a.attnum", heapOid);
	rc = SPI_execute(q.data, true, 0);
	if (rc != SPI_OK_SELECT)
		elog(ERROR, "lake_sync: cannot read attributes of %u", heapOid);

	ri->natts = SPI_processed;
	ri->attNames = MemoryContextAlloc(CurrentMemoryContext, sizeof(char *) * ri->natts);
	ri->attTypes = palloc(sizeof(Oid) * ri->natts);
	ri->isKey = palloc(sizeof(bool) * ri->natts);
	for (int i = 0; i < ri->natts; i++)
	{
		bool		isnull;
		HeapTuple	tup = SPI_tuptable->vals[i];
		TupleDesc	td = SPI_tuptable->tupdesc;

		ri->attNames[i] = pstrdup(SPI_getvalue(tup, td, 1));
		ri->attTypes[i] = (Oid) DatumGetInt32(SPI_getbinval(tup, td, 2, &isnull));
		ri->isKey[i] = DatumGetBool(SPI_getbinval(tup, td, 3, &isnull));
		if (ri->isKey[i])
			ri->nkeys++;
	}
	return ri;
}

/* ---- applying one tuple ------------------------------------------------ */

static void
exec_with_text_params(const char *sql, int nargs, Oid *argtypes, char **vals)
{
	Datum	   *values = palloc(sizeof(Datum) * Max(nargs, 1));
	char	   *nulls = palloc(Max(nargs, 1));
	int			rc;

	for (int i = 0; i < nargs; i++)
	{
		if (vals[i] == NULL)
		{
			values[i] = (Datum) 0;
			nulls[i] = 'n';
		}
		else
		{
			Oid			infunc;
			Oid			ioparam;

			getTypeInputInfo(argtypes[i], &infunc, &ioparam);
			values[i] = OidInputFunctionCall(infunc, vals[i], ioparam, -1);
			nulls[i] = ' ';
		}
	}
	rc = SPI_execute_with_args(sql, nargs, argtypes, values, nulls, false, 0);
	if (rc < 0)
		elog(ERROR, "lake_sync: SPI error %d running: %s", rc, sql);
}

/* DELETE FROM mirror WHERE key1 = $1 AND key2 = $2 ... */
static void
apply_delete(RelInfo *ri, DecodedTuple *keyTuple)
{
	StringInfoData sql;
	Oid		   *types = palloc(sizeof(Oid) * ri->nkeys);
	char	  **vals = palloc(sizeof(char *) * ri->nkeys);
	int			n = 0;

	initStringInfo(&sql);
	appendStringInfo(&sql, "DELETE FROM %s WHERE ", ri->mirrorQualName);
	for (int i = 0; i < ri->natts && i < keyTuple->natts; i++)
	{
		if (!ri->isKey[i])
			continue;
		appendStringInfo(&sql, "%s%s = $%d", n ? " AND " : "",
						 quote_identifier(ri->attNames[i]), n + 1);
		types[n] = ri->attTypes[i];
		vals[n] = keyTuple->val[i];
		n++;
	}
	exec_with_text_params(sql.data, n, types, vals);
}

/*
 * Upsert as DELETE-by-key + INSERT. Iceberg tables have no unique
 * constraints, so INSERT .. ON CONFLICT is not available.
 * Unchanged-TOAST columns ('u') are not expected: the heap should use
 * REPLICA IDENTITY FULL, or the mirror update fetches the old value.
 */
static void
apply_upsert(RelInfo *ri, DecodedTuple *newTuple)
{
	StringInfoData cols;
	StringInfoData params;
	Oid		   *types = palloc(sizeof(Oid) * ri->natts);
	char	  **vals = palloc(sizeof(char *) * ri->natts);
	StringInfoData sql;

	for (int i = 0; i < ri->natts && i < newTuple->natts; i++)
		if (newTuple->kind[i] == 'u')
			ereport(ERROR,
					(errmsg("lake_sync: unchanged TOAST value for column \"%s\"",
							ri->attNames[i]),
					 errhint("ALTER TABLE ... REPLICA IDENTITY FULL on the heap table.")));

	/* remove any existing row with this key (UPDATE, or initial-copy overlap) */
	apply_delete(ri, newTuple);

	initStringInfo(&cols);
	initStringInfo(&params);
	for (int i = 0; i < ri->natts && i < newTuple->natts; i++)
	{
		appendStringInfo(&cols, "%s%s", i ? ", " : "", quote_identifier(ri->attNames[i]));
		appendStringInfo(&params, "%s$%d", i ? ", " : "", i + 1);
		types[i] = ri->attTypes[i];
		vals[i] = newTuple->val[i];	/* NULL for kind 'n' */
	}
	initStringInfo(&sql);
	appendStringInfo(&sql, "INSERT INTO %s (%s) VALUES (%s)",
					 ri->mirrorQualName, cols.data, params.data);
	exec_with_text_params(sql.data, ri->natts, types, vals);
}

/* ---- apply_changes(regclass, int) -------------------------------------- */

/*
 * Pull up to max_changes messages from the table's slot and replay them.
 * Returns the number of row changes applied.
 *
 * Atomicity: the slot is read with *_peek_binary_changes, rows are applied and
 * last_sync_lsn is recorded in one transaction. The slot is advanced by a
 * separate transaction (advance_slot) after commit. A crash in between simply
 * replays the batch; upsert = delete+insert and delete is idempotent.
 */
static int64
apply_changes_core(Oid heapOid, int32 maxChanges, int64 *peekedOut, char **lastLsnOut)
{
	StringInfoData q;
	int64		applied = 0;
	uint64		skipLsn = 0;
	uint64		peeked = 0;
	int			rc;
	char	   *slot = NULL;
	char	   *pub = NULL;
	Oid			mirrorOid = InvalidOid;
	RelInfo    *ri;
	char	   *lastLsn = NULL;
	uint64		nrows;
	SPITupleTable *tuptable;
	TupleDesc	tupdesc;

	if (SPI_connect() != SPI_OK_CONNECT)
		elog(ERROR, "lake_sync: SPI_connect failed");

	/* look up sync metadata */
	initStringInfo(&q);
	appendStringInfo(&q,
					 "SELECT replication_slot_name, publication_name, mirror_table_oid::int8, "
					 "(COALESCE(last_sync_lsn, '0/0'::pg_lsn) - '0/0'::pg_lsn)::int8 "
					 "FROM lake_sync.sync_tables "
					 "WHERE heap_table_oid = %u AND sync_state IN ('ACTIVE','INITIALIZING')",
					 heapOid);
	rc = SPI_execute(q.data, true, 1);
	if (rc != SPI_OK_SELECT || SPI_processed != 1)
	{
		SPI_finish();
		if (peekedOut)
			*peekedOut = 0;
		return 0;
	}
	{
		bool		isnull;

		slot = MemoryContextStrdup(CurrentMemoryContext,
								   SPI_getvalue(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 1));
		pub = MemoryContextStrdup(CurrentMemoryContext,
								  SPI_getvalue(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 2));
		mirrorOid = (Oid) DatumGetInt64(SPI_getbinval(SPI_tuptable->vals[0],
													  SPI_tuptable->tupdesc, 3, &isnull));
		skipLsn = (uint64) DatumGetInt64(SPI_getbinval(SPI_tuptable->vals[0],
													   SPI_tuptable->tupdesc, 4, &isnull));
	}

	ri = load_relinfo(heapOid, mirrorOid);

	/* peek (do not consume) the next batch of pgoutput messages */
	resetStringInfo(&q);
	appendStringInfo(&q,
					 "SELECT lsn::text, data FROM pg_logical_slot_peek_binary_changes("
					 "%s, NULL, %d, 'proto_version', '1', 'publication_names', %s)",
					 quote_literal_cstr(slot), maxChanges, quote_literal_cstr(pub));
	rc = SPI_execute(q.data, false, 0);
	if (rc != SPI_OK_SELECT)
		elog(ERROR, "lake_sync: cannot peek slot %s", slot);

	nrows = SPI_processed;
	peeked = nrows;
	tuptable = SPI_tuptable;
	tupdesc = tuptable->tupdesc;

	for (uint64 r = 0; r < nrows; r++)
	{
		bool		isnull;
		bytea	   *data;
		Cursor		c;
		uint8		msgType;

		char	   *lsnStr = SPI_getvalue(tuptable->vals[r], tupdesc, 1);
		uint64		lsnVal;
		uint32		hi,
					lo;

		if (sscanf(lsnStr, "%X/%X", &hi, &lo) != 2)
			elog(ERROR, "lake_sync: bad lsn %s", lsnStr);
		lsnVal = ((uint64) hi << 32) | lo;
		if (lsnVal <= skipLsn)
			continue;			/* already applied before a crash/replay */
		lastLsn = lsnStr;
		data = DatumGetByteaPP(SPI_getbinval(tuptable->vals[r], tupdesc, 2, &isnull));
		c.p = VARDATA_ANY(data);
		c.end = c.p + VARSIZE_ANY_EXHDR(data);
		msgType = get_u8(&c);

		switch (msgType)
		{
			case 'I':
				{
					DecodedTuple *t;

					(void) get_u32(&c);	/* relation id */
					if (get_u8(&c) != 'N')
						elog(ERROR, "lake_sync: bad INSERT message");
					t = read_tuple(&c);
					apply_upsert(ri, t);
					applied++;
					break;
				}
			case 'U':
				{
					DecodedTuple *oldT = NULL;
					DecodedTuple *newT;
					uint8		k;

					(void) get_u32(&c);
					k = get_u8(&c);
					if (k == 'K' || k == 'O')
					{
						oldT = read_tuple(&c);
						k = get_u8(&c);
					}
					if (k != 'N')
						elog(ERROR, "lake_sync: bad UPDATE message");
					newT = read_tuple(&c);
					/* key changed: drop the old key first */
					if (oldT)
						apply_delete(ri, oldT);
					apply_upsert(ri, newT);
					applied++;
					break;
				}
			case 'D':
				{
					DecodedTuple *t;

					(void) get_u32(&c);
					(void) get_u8(&c);	/* 'K' or 'O' */
					t = read_tuple(&c);
					apply_delete(ri, t);
					applied++;
					break;
				}
			case 'T':
				{
					/* TRUNCATE */
					resetStringInfo(&q);
					appendStringInfo(&q, "DELETE FROM %s", ri->mirrorQualName);
					SPI_execute(q.data, false, 0);
					applied++;
					break;
				}
			default:
				/* B, C, R, Y, O ... carry no row changes */
				break;
		}
	}

	/*
	 * Record progress in the same transaction as the mirror writes. The slot
	 * itself is advanced later by pg_lake_sync_advance_slot, only after this
	 * transaction has committed (crash-safe: a replay is idempotent).
	 */
	if (lastLsn != NULL)
	{
		resetStringInfo(&q);
		appendStringInfo(&q,
						 "UPDATE lake_sync.sync_tables SET last_sync_lsn = %s::pg_lsn, "
						 "last_sync_time = now(), sync_state = 'ACTIVE', error_message = NULL "
						 "WHERE heap_table_oid = %u",
						 quote_literal_cstr(lastLsn), heapOid);
		SPI_execute(q.data, false, 0);
	}
	else
	{
		/* nothing to apply: we are caught up, refresh the lag clock */
		resetStringInfo(&q);
		appendStringInfo(&q,
						 "UPDATE lake_sync.sync_tables SET last_sync_time = now() "
						 "WHERE heap_table_oid = %u AND sync_state = 'ACTIVE'", heapOid);
		SPI_execute(q.data, false, 0);
	}

	if (lastLsnOut)
		*lastLsnOut = lastLsn ? pstrdup(lastLsn) : NULL;
	if (peekedOut)
		*peekedOut = (int64) peeked;
	SPI_finish();
	return applied;
}

Datum
pg_lake_sync_apply_changes(PG_FUNCTION_ARGS)
{
	PG_RETURN_INT64(apply_changes_core(PG_GETARG_OID(0), PG_GETARG_INT32(1), NULL, NULL));
}

/* apply_changes_ex(regclass, int) -> (applied, peeked) */
Datum
pg_lake_sync_apply_changes_ex(PG_FUNCTION_ARGS)
{
	int64		peeked = 0;
	int64		applied;
	TupleDesc	td;
	Datum		vals[2];
	bool		nulls[2] = {false, false};

	applied = apply_changes_core(PG_GETARG_OID(0), PG_GETARG_INT32(1), &peeked, NULL);
	if (get_call_result_type(fcinfo, NULL, &td) != TYPEFUNC_COMPOSITE)
		elog(ERROR, "lake_sync: return type must be a row type");
	td = BlessTupleDesc(td);
	vals[0] = Int64GetDatum(applied);
	vals[1] = Int64GetDatum(peeked);
	PG_RETURN_DATUM(HeapTupleGetDatum(heap_form_tuple(td, vals, nulls)));
}

/*
 * advance_slot(regclass): move the slot to last_sync_lsn, which is already
 * committed together with the mirror writes. Must run in its own transaction
 * after apply_changes committed.
 */
Datum
pg_lake_sync_advance_slot(PG_FUNCTION_ARGS)
{
	Oid			heapOid = PG_GETARG_OID(0);
	StringInfoData q;

	if (SPI_connect() != SPI_OK_CONNECT)
		elog(ERROR, "lake_sync: SPI_connect failed");

	initStringInfo(&q);
	appendStringInfo(&q,
					 "SELECT pg_replication_slot_advance(replication_slot_name, last_sync_lsn) "
					 "FROM lake_sync.sync_tables "
					 "WHERE heap_table_oid = %u AND last_sync_lsn IS NOT NULL "
					 "AND sync_state = 'ACTIVE' "
					 "AND last_sync_lsn > (SELECT confirmed_flush_lsn FROM pg_replication_slots "
					 "WHERE slot_name = replication_slot_name)",
					 heapOid);
	SPI_execute(q.data, false, 0);
	SPI_finish();
	PG_RETURN_VOID();
}

/* ---- base worker ------------------------------------------------------- */

#include "storage/lock.h"

/*
 * Per-table advisory lock shared with force_sync_proc / reset_sync_proc.
 * Same tag as pg_advisory_lock(bigint) with key (LAKE_SYNC_LOCK_CLASS << 32) | heap.
 */
#define LAKE_SYNC_LOCK_CLASS 0x4C4B5359	/* "LKSY" */

static void
lake_sync_locktag(LOCKTAG *tag, Oid heapOid)
{
	uint64		key = ((uint64) LAKE_SYNC_LOCK_CLASS << 32) | (uint64) heapOid;

	SET_LOCKTAG_ADVISORY(*tag, MyDatabaseId, (uint32) (key >> 32), (uint32) key, 1);
}

/* session lock, no wait: false if a force/reset currently owns the table */
static bool
lake_sync_try_table_lock(Oid heapOid)
{
	LOCKTAG		tag;

	lake_sync_locktag(&tag, heapOid);
	return LockAcquire(&tag, ExclusiveLock, true, true) != LOCKACQUIRE_NOT_AVAIL;
}

static void
lake_sync_release_table_lock(Oid heapOid)
{
	LOCKTAG		tag;

	lake_sync_locktag(&tag, heapOid);
	(void) LockRelease(&tag, ExclusiveLock, true);
}

/* record an error on one table without killing the worker */
static void
mark_table_error(Oid heapOid, const char *msg)
{
	StringInfoData q;

	START_TRANSACTION();
	{
		SPI_connect();
		initStringInfo(&q);
		appendStringInfo(&q,
						 "UPDATE lake_sync.sync_tables SET sync_state = 'ERROR', "
						 "error_message = %s WHERE heap_table_oid = %u",
						 quote_literal_cstr(msg), heapOid);
		SPI_execute(q.data, false, 0);
		SPI_finish();
	}
	END_TRANSACTION();
}

/* mirror's table-level SELECT grants follow the heap's; runs in its own transaction */
static void
sync_acl_for_table(Oid heapOid)
{
	StringInfoData q;

	if (SPI_connect() != SPI_OK_CONNECT)
		elog(ERROR, "lake_sync: SPI_connect failed");
	initStringInfo(&q);
	appendStringInfo(&q, "SELECT lake_sync.sync_acl(%u::oid::regclass)", heapOid);
	SPI_execute(q.data, false, 0);
	SPI_finish();
}

Datum
pg_lake_sync_main_worker(PG_FUNCTION_ARGS)
{
	MemoryContext workerCtx = AllocSetContextCreate(TopMemoryContext,
													"lake_sync worker",
													ALLOCSET_DEFAULT_SIZES);

	while (!TerminationRequested)
	{
		List	   *oids = NIL;
		ListCell   *lc;

		MemoryContextReset(workerCtx);
		CHECK_FOR_INTERRUPTS();

		/* tables created with CREATE TABLE ... USING sync: create their mirrors first */
		{
			MemoryContext pendingOuter = CurrentMemoryContext;

			PG_TRY();
			{
				lake_sync_process_pending_creates();
			}
			PG_CATCH();
			{
				ErrorData  *pendingErr;

				MemoryContextSwitchTo(pendingOuter);
				pendingErr = CopyErrorData();
				FlushErrorState();
				ereport(WARNING,
						(errmsg("lake_sync: processing pending creates failed: %s",
								pendingErr->message)));
				FreeErrorData(pendingErr);
			}
			PG_END_TRY();
		}

		/* list the tables that need applying */
		START_TRANSACTION();
		{
			SPI_connect();
			if (SPI_execute("SELECT heap_table_oid::int8 FROM lake_sync.sync_tables "
							"WHERE sync_state = 'ACTIVE'", true, 0) == SPI_OK_SELECT)
			{
				for (uint64 i = 0; i < SPI_processed; i++)
				{
					bool		isnull;
					int64		v = DatumGetInt64(SPI_getbinval(SPI_tuptable->vals[i],
															SPI_tuptable->tupdesc, 1, &isnull));

					MemoryContext old = MemoryContextSwitchTo(workerCtx);

					oids = lappend_oid(oids, (Oid) v);
					MemoryContextSwitchTo(old);
				}
			}
			SPI_finish();
		}
		END_TRANSACTION();

		foreach(lc, oids)
		{
			Oid			heapOid = lfirst_oid(lc);
			MemoryContext outer = CurrentMemoryContext;

			/* a force_sync / reset_sync owns this table right now: skip it this round */
			if (!lake_sync_try_table_lock(heapOid))
				continue;

			PG_TRY();
			{
				START_TRANSACTION();
				{
					DirectFunctionCall2(pg_lake_sync_apply_changes,
										ObjectIdGetDatum(heapOid),
										Int32GetDatum(SyncBatchSize));
				}
				END_TRANSACTION();

				/* apply committed: only now is it safe to advance the slot */
				START_TRANSACTION();
				{
					DirectFunctionCall1(pg_lake_sync_advance_slot,
										ObjectIdGetDatum(heapOid));
				}
				END_TRANSACTION();

				/* pick up GRANT/REVOKE made on the heap */
				START_TRANSACTION();
				{
					sync_acl_for_table(heapOid);
				}
				END_TRANSACTION();
			}
			PG_CATCH();
			{
				ErrorData  *edata;

				MemoryContextSwitchTo(outer);
				edata = CopyErrorData();
				FlushErrorState();
				/* session locks survive abort: release before anything else can throw */
				lake_sync_release_table_lock(heapOid);
				mark_table_error(heapOid, edata->message);
				FreeErrorData(edata);
				continue;
			}
			PG_END_TRY();

			lake_sync_release_table_lock(heapOid);
		}

		LightSleep(SyncPollIntervalMs);
	}

	PG_RETURN_POINTER(NULL);
}
