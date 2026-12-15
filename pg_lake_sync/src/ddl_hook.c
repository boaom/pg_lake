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

/* ---- ALTER TABLE on a synced heap: mirror the column change ------------ */

/* mirror oid of a synced heap table, or InvalidOid */
static Oid
sync_mirror_of(Oid heap)
{
	Oid			types[1] = {OIDOID};
	Datum		values[1];
	Oid			mirror = InvalidOid;

	if (!OidIsValid(heap) || RecoveryInProgress() ||
		!OidIsValid(get_extension_oid("pg_lake_sync", true)))
		return InvalidOid;
	values[0] = ObjectIdGetDatum(heap);
	if (SPI_connect() != SPI_OK_CONNECT)
		elog(ERROR, "lake_sync: SPI_connect failed");
	if (SPI_execute_with_args("SELECT mirror_table_oid::int8 FROM lake_sync.sync_tables "
							  "WHERE heap_table_oid = $1",
							  1, types, values, NULL, true, 1) == SPI_OK_SELECT &&
		SPI_processed == 1)
	{
		bool		isnull;
		Datum		d = SPI_getbinval(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 1, &isnull);

		if (!isnull)
			mirror = (Oid) DatumGetInt64(d);
	}
	SPI_finish();
	return mirror;
}

static char *
mirror_qual_name(Oid mirror)
{
	char	   *rel = get_rel_name(mirror);

	if (rel == NULL)
		ereport(ERROR, (errmsg("lake_sync: mirror table %u does not exist", mirror)));
	return psprintf("%s.%s",
					quote_identifier(get_namespace_name(get_rel_namespace(mirror))),
					quote_identifier(rel));
}

/* run DDL on the mirror as superuser, in the caller's transaction */
static void
run_mirror_ddl(List *stmts)
{
	Oid			saveUser;
	int			saveSec;
	ListCell   *lc;

	if (stmts == NIL)
		return;
	GetUserIdAndSecContext(&saveUser, &saveSec);
	SetUserIdAndSecContext(BOOTSTRAP_SUPERUSERID, saveSec | SECURITY_LOCAL_USERID_CHANGE);
	if (SPI_connect() != SPI_OK_CONNECT)
		elog(ERROR, "lake_sync: SPI_connect failed");
	foreach(lc, stmts)
	{
		const char *sql = (const char *) lfirst(lc);

		if (SPI_execute(sql, false, 0) < 0)
			elog(ERROR, "lake_sync: cannot apply to mirror: %s", sql);
	}
	SPI_finish();
	SetUserIdAndSecContext(saveUser, saveSec);
}

/*
 * Before the ALTER runs: reject what the mirror cannot follow, remember the
 * column changes. *addCols gets names of added columns (their final type is
 * read from the catalog afterwards); *stmts gets ready DDL for drops.
 */
static void
plan_alter_table(AlterTableStmt *ats, Oid mirror, List **addCols, List **stmts)
{
	ListCell   *lc;
	char	   *mq = mirror_qual_name(mirror);

	foreach(lc, ats->cmds)
	{
		AlterTableCmd *cmd = (AlterTableCmd *) lfirst(lc);

		switch (cmd->subtype)
		{
			case AT_AddColumn:
				*addCols = lappend(*addCols, pstrdup(((ColumnDef *) cmd->def)->colname));
				break;
			case AT_DropColumn:
				*stmts = lappend(*stmts, psprintf("ALTER FOREIGN TABLE %s DROP COLUMN IF EXISTS %s",
												  mq, quote_identifier(cmd->name)));
				break;
			case AT_AlterColumnType:
				ereport(ERROR,
						(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
						 errmsg("lake_sync: cannot change the type of column \"%s\" of a synced table",
								cmd->name),
						 errhint("Run lake_sync.drop_sync first, then create the sync again.")));
				break;
			default:
				break;
		}
	}
}

/*
 * Default expression of a heap column (or NULL), copied into the caller's
 * context. *fast is atthasmissing: PG only uses a fast default for
 * non-volatile defaults, so true means the expression gives the same value
 * on the mirror as it gave on the heap.
 */
static char *
column_default_sql(Oid heap, AttrNumber att, bool *fast)
{
	MemoryContext caller = CurrentMemoryContext;
	Oid			types[2] = {OIDOID, INT2OID};
	Datum		values[2];
	char	   *res = NULL;

	*fast = false;
	values[0] = ObjectIdGetDatum(heap);
	values[1] = Int16GetDatum(att);
	if (SPI_connect() != SPI_OK_CONNECT)
		elog(ERROR, "lake_sync: SPI_connect failed");
	if (SPI_execute_with_args("SELECT pg_get_expr(d.adbin, d.adrelid), a.atthasmissing "
							  "FROM pg_attribute a JOIN pg_attrdef d "
							  "  ON d.adrelid = a.attrelid AND d.adnum = a.attnum "
							  "WHERE a.attrelid = $1 AND a.attnum = $2",
							  2, types, values, NULL, false, 1) == SPI_OK_SELECT &&
		SPI_processed == 1)
	{
		bool		isnull;
		char	   *s = SPI_getvalue(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 1);
		Datum		d = SPI_getbinval(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 2, &isnull);

		*fast = !isnull && DatumGetBool(d);
		if (s)
			res = MemoryContextStrdup(caller, s);
	}
	SPI_finish();
	return res;
}

static List *
add_column_stmts(Oid heap, Oid mirror, List *addCols)
{
	List	   *stmts = NIL;
	ListCell   *lc;
	char	   *mq = mirror_qual_name(mirror);

	foreach(lc, addCols)
	{
		const char *col = (const char *) lfirst(lc);
		AttrNumber	att = get_attnum(heap, col);
		Oid			typ;
		int32		typmod;
		Oid			coll;

		if (att == InvalidAttrNumber)
			continue;			/* ADD COLUMN IF NOT EXISTS that did nothing */
		get_atttypetypmodcoll(heap, att, &typ, &typmod, &coll);
		stmts = lappend(stmts, psprintf("ALTER FOREIGN TABLE %s ADD COLUMN IF NOT EXISTS %s %s",
										mq, quote_identifier(col),
										format_type_with_typemod(typ, typmod)));

		/* existing heap rows got the default; give existing mirror rows the same */
		{
			bool		fast;
			char	   *def = column_default_sql(heap, att, &fast);

			if (def != NULL && fast)
				stmts = lappend(stmts, psprintf("UPDATE %s SET %s = (%s)::%s",
												mq, quote_identifier(col), def,
												format_type_with_typemod(typ, typmod)));
			else if (def != NULL)
				ereport(WARNING,
						(errmsg("lake_sync: existing mirror rows keep NULL in new column \"%s\"", col),
						 errdetail("The default is volatile or generated, so the heap was rewritten without logical changes."),
						 errhint("Run lake_sync.reset_sync on the table to recopy it.")));
		}
	}
	return stmts;
}

static void
lake_sync_process_utility(PlannedStmt *pstmt, const char *queryString,
						  bool readOnlyTree, ProcessUtilityContext context,
						  ParamListInfo params, QueryEnvironment *queryEnv,
						  DestReceiver *dest, QueryCompletion *qc)
{
	Node	   *parsetree = pstmt->utilityStmt;
	RangeVar   *syncRel = NULL;
	Oid			alterHeap = InvalidOid;
	Oid			alterMirror = InvalidOid;
	List	   *addCols = NIL;
	List	   *mirrorStmts = NIL;

	if (IsA(parsetree, AlterTableStmt) &&
		((AlterTableStmt *) parsetree)->objtype == OBJECT_TABLE)
	{
		AlterTableStmt *ats = (AlterTableStmt *) parsetree;

		alterHeap = RangeVarGetRelid(ats->relation, NoLock, true);
		alterMirror = sync_mirror_of(alterHeap);
		if (OidIsValid(alterMirror))
			plan_alter_table(ats, alterMirror, &addCols, &mirrorStmts);
	}
	else if (IsA(parsetree, RenameStmt) &&
			 ((RenameStmt *) parsetree)->renameType == OBJECT_COLUMN &&
			 ((RenameStmt *) parsetree)->relationType == OBJECT_TABLE)
	{
		RenameStmt *rs = (RenameStmt *) parsetree;

		alterHeap = RangeVarGetRelid(rs->relation, NoLock, true);
		alterMirror = sync_mirror_of(alterHeap);
		if (OidIsValid(alterMirror))
			mirrorStmts = lappend(mirrorStmts,
								  psprintf("ALTER FOREIGN TABLE %s RENAME COLUMN %s TO %s",
										   mirror_qual_name(alterMirror),
										   quote_identifier(rs->subname),
										   quote_identifier(rs->newname)));
	}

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

	if (OidIsValid(alterMirror))
	{
		CommandCounterIncrement();	/* see the new heap columns */
		run_mirror_ddl(list_concat(mirrorStmts,
								   add_column_stmts(alterHeap, alterMirror, addCols)));
	}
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
