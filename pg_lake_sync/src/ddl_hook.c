/*
 * ddl_hook.c
 *
 * CREATE TABLE ... USING sync
 *
 * A ProcessUtility hook strips the (non-existent) table access method "sync",
 * so the table is created as an ordinary heap table, and queues it in
 * lake_sync.pending_creates (inside the creating transaction, so a ROLLBACK
 * drops the queue entry too). The main sync worker picks the queue up after the
 * creating transaction has committed and runs create_sync for it through a
 * short-lived task worker (see task.c): a logical slot cannot be created in a
 * transaction that has written, and the task worker only sees committed tables.
 *
 * The mirror therefore appears shortly after COMMIT, within
 * lake_sync.poll_interval_ms plus the time of the initial copy. Failures are
 * kept in lake_sync.pending_creates.error_message; a failed entry is not
 * retried automatically.
 *
 * Only plain CREATE TABLE is handled (not CREATE TABLE AS). The library must be
 * in shared_preload_libraries, otherwise the hook is not installed in every
 * backend.
 *
 * NOTE: compiles against PG 16 headers and the real pg_lake headers; runtime
 * behavior has not been tested yet.
 */
#include "postgres.h"

#include "access/xact.h"
#include "access/xlog.h"
#include "catalog/namespace.h"
#include "catalog/pg_authid.h"
#include "catalog/pg_class.h"
#include "catalog/pg_type.h"
#include "commands/extension.h"
#include "executor/spi.h"
#include "miscadmin.h"
#include "nodes/parsenodes.h"
#include "tcop/utility.h"
#include "utils/builtins.h"
#include "utils/lsyscache.h"
#include "utils/memutils.h"
#include "utils/snapmgr.h"

#include "pg_extension_base/base_workers.h"

extern bool lake_sync_run_task(const char *op, Oid heap, const char *arg,
							   Oid userid, char **errmsg);

void		lake_sync_ddl_init(void);
void		lake_sync_process_pending_creates(void);

static ProcessUtility_hook_type PrevProcessUtility = NULL;

typedef struct PendingCreate
{
	Oid			heap;
	char	   *storage;
	Oid			userid;
} PendingCreate;

static void lake_sync_process_utility(PlannedStmt *pstmt, const char *queryString,
									  bool readOnlyTree, ProcessUtilityContext context,
									  ParamListInfo params, QueryEnvironment *queryEnv,
									  DestReceiver *dest, QueryCompletion *qc);

void
lake_sync_ddl_init(void)
{
	PrevProcessUtility = ProcessUtility_hook;
	ProcessUtility_hook = lake_sync_process_utility;
}

/* ---- creating backend: queue the new table ----------------------------- */

static void
queue_pending_create(Oid heap)
{
	Oid			saveUser;
	int			saveSec;
	Oid			types[3] = {OIDOID, TEXTOID, OIDOID};
	Datum		values[3];

	GetUserIdAndSecContext(&saveUser, &saveSec);
	values[0] = ObjectIdGetDatum(heap);
	values[1] = CStringGetTextDatum("duckdb");
	values[2] = ObjectIdGetDatum(saveUser);

	/* ordinary users have no INSERT right on the queue: write it as superuser */
	SetUserIdAndSecContext(BOOTSTRAP_SUPERUSERID, saveSec | SECURITY_LOCAL_USERID_CHANGE);
	if (SPI_connect() != SPI_OK_CONNECT)
		elog(ERROR, "lake_sync: SPI_connect failed");
	if (SPI_execute_with_args("INSERT INTO lake_sync.pending_creates (heap_table_oid, mirror_storage, userid) "
							  "VALUES ($1, $2, $3) "
							  "ON CONFLICT (heap_table_oid) DO UPDATE SET error_message = NULL, queued_at = now()",
							  3, types, values, NULL, false, 0) < 0)
		elog(ERROR, "lake_sync: cannot queue table %u for sync", heap);
	SPI_finish();
	SetUserIdAndSecContext(saveUser, saveSec);
}

static void
lake_sync_process_utility(PlannedStmt *pstmt, const char *queryString,
						  bool readOnlyTree, ProcessUtilityContext context,
						  ParamListInfo params, QueryEnvironment *queryEnv,
						  DestReceiver *dest, QueryCompletion *qc)
{
	Node	   *parsetree = pstmt->utilityStmt;
	RangeVar   *syncRel = NULL;

	if (IsA(parsetree, CreateStmt))
	{
		CreateStmt *cs = (CreateStmt *) parsetree;

		if (cs->accessMethod != NULL && strcmp(cs->accessMethod, "sync") == 0 &&
			!RecoveryInProgress() &&
			OidIsValid(get_extension_oid("pg_lake_sync", true)))
		{
			if (cs->relation->relpersistence != RELPERSISTENCE_PERMANENT)
				ereport(ERROR,
						(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
						 errmsg("temporary and unlogged tables cannot use access method \"sync\"")));
			if (cs->partbound != NULL)
				ereport(ERROR,
						(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
						 errmsg("a partition cannot use access method \"sync\""),
						 errhint("Create the sync on the partitioned parent table.")));

			if (readOnlyTree)
			{
				pstmt = copyObject(pstmt);
				cs = (CreateStmt *) pstmt->utilityStmt;
			}
			cs->accessMethod = NULL;	/* plain heap table */
			syncRel = cs->relation;
		}
	}

	if (PrevProcessUtility)
		PrevProcessUtility(pstmt, queryString, readOnlyTree, context,
						   params, queryEnv, dest, qc);
	else
		standard_ProcessUtility(pstmt, queryString, readOnlyTree, context,
								params, queryEnv, dest, qc);

	if (syncRel != NULL)
		queue_pending_create(RangeVarGetRelid(syncRel, NoLock, false));
}

/* ---- sync worker: run the queued creates ------------------------------- */

static void
finish_pending(Oid heap, bool ok, const char *err)
{
	Oid			types[2] = {OIDOID, TEXTOID};
	Datum		values[2];

	values[0] = ObjectIdGetDatum(heap);
	if (SPI_connect() != SPI_OK_CONNECT)
		elog(ERROR, "lake_sync: SPI_connect failed");
	if (ok)
		(void) SPI_execute_with_args("DELETE FROM lake_sync.pending_creates WHERE heap_table_oid = $1",
									 1, types, values, NULL, false, 0);
	else
	{
		values[1] = CStringGetTextDatum(err ? err : "lake_sync create failed");
		(void) SPI_execute_with_args("UPDATE lake_sync.pending_creates SET error_message = $2 "
									 "WHERE heap_table_oid = $1",
									 2, types, values, NULL, false, 0);
	}
	SPI_finish();
}

/*
 * Called by the main worker once per round. Blocks while a table is copied,
 * so other tables are not applied meanwhile.
 */
void
lake_sync_process_pending_creates(void)
{
	MemoryContext ctx = AllocSetContextCreate(TopMemoryContext,
											  "lake_sync pending creates",
											  ALLOCSET_DEFAULT_SIZES);
	List	   *items = NIL;
	ListCell   *lc;

	START_TRANSACTION();
	{
		SPI_connect();
		if (SPI_execute("SELECT heap_table_oid::int8, mirror_storage, userid::int8 "
						"FROM lake_sync.pending_creates WHERE error_message IS NULL "
						"ORDER BY queued_at", true, 0) == SPI_OK_SELECT)
		{
			for (uint64 i = 0; i < SPI_processed; i++)
			{
				bool		isnull;
				HeapTuple	tup = SPI_tuptable->vals[i];
				TupleDesc	td = SPI_tuptable->tupdesc;
				MemoryContext old = MemoryContextSwitchTo(ctx);
				PendingCreate *p = palloc(sizeof(PendingCreate));

				p->heap = (Oid) DatumGetInt64(SPI_getbinval(tup, td, 1, &isnull));
				p->storage = pstrdup(SPI_getvalue(tup, td, 2));
				p->userid = (Oid) DatumGetInt64(SPI_getbinval(tup, td, 3, &isnull));
				items = lappend(items, p);
				MemoryContextSwitchTo(old);
			}
		}
		SPI_finish();
	}
	END_TRANSACTION();

	foreach(lc, items)
	{
		PendingCreate *p = (PendingCreate *) lfirst(lc);

		START_TRANSACTION();
		{
			char	   *err = NULL;

			if (get_rel_name(p->heap) == NULL)
				finish_pending(p->heap, true, NULL);	/* table was dropped meanwhile */
			else
			{
				bool		ok = lake_sync_run_task("create", p->heap, p->storage,
													p->userid, &err);

				finish_pending(p->heap, ok, err);
				if (!ok)
					ereport(WARNING,
							(errmsg("lake_sync: CREATE TABLE ... USING sync failed for table %u: %s",
									p->heap, err ? err : "unknown error")));
			}
		}
		END_TRANSACTION();
	}

	MemoryContextDelete(ctx);
}
