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
 * USING sync is handled for plain CREATE TABLE only (not CREATE TABLE AS).
 *
 * CREATE TABLE ... USING duckdb and CREATE TABLE ... USING duckdb AS SELECT
 * (DuckDB column-store tables, DuckDB 加速功能.md 列存表) are rewritten to
 * USING iceberg before pg_lake_table's own utility hook sees them, so they
 * become pg_lake iceberg tables (relkind 'f') with query pushdown. pg_lake_table
 * itself rejects TEMP and UNLOGGED variants, and ALTER COLUMN ... TYPE except
 * the Iceberg type promotions (int2 -> int4 -> int8, float4 -> float8, wider
 * numeric precision at the same scale).
 *
 * Since 1.17 every table created this way is listed in
 * lake_sync.column_store_tables (registered after the utility command runs, and
 * removed after DROP / DROP OWNED, because sql_drop does not report pg_lake
 * foreign tables). router.c requires full query pushdown for UPDATE / DELETE on
 * listed tables. With the 1.17 library on an older schema nothing is listed.
 *
 * CREATE EXTENSION pg_lake CASCADE also installs pg_lake_sync (only with
 * CASCADE, so a pg_dump restore that creates each extension separately is not
 * affected).
 *
 * The library must be in shared_preload_libraries, otherwise the hook is not
 * installed in every backend.
 *
 * Runtime coverage: test/runtime_verify_using_duckdb.sql,
 * test/runtime_verify_drop_extension.sql and the other runtime_verify_* scripts.
 */
#include "postgres.h"

#include "access/xact.h"
#include "access/xlog.h"
#include "catalog/namespace.h"
#include "catalog/pg_authid.h"
#include "catalog/pg_class.h"
#include "catalog/pg_type.h"
#include "commands/defrem.h"
#include "commands/extension.h"
#include "executor/spi.h"
#include "miscadmin.h"
#include "nodes/makefuncs.h"
#include "nodes/parsenodes.h"
#include "parser/parse_type.h"
#include "replication/slot.h"
#include "storage/spin.h"
#include "tcop/utility.h"
#include "utils/builtins.h"
#include "utils/guc.h"
#include "utils/inval.h"
#include "utils/lsyscache.h"
#include "utils/memutils.h"
#include "utils/snapmgr.h"
#include "utils/syscache.h"

#include "pg_extension_base/base_workers.h"
#include "pg_lake/ddl/utility_hook.h"
#include "pg_lake/pgduck/numeric.h"
#include "pg_lake/util/rel_utils.h"

extern bool lake_sync_run_task(const char *op, Oid heap, const char *arg,
							   Oid userid, char **errmsg);

void		lake_sync_ddl_init(void);
void		lake_sync_process_pending_creates(void);

static ProcessUtility_hook_type PrevProcessUtility = NULL;

/* access method name of DuckDB column-store tables (USING duckdb) */
static bool
is_duckdb_am(const char *am)
{
	return am != NULL && pg_strcasecmp(am, "duckdb") == 0;
}

/*
 * lake_sync.column_store_tables (1.17) lists the tables created with CREATE
 * TABLE ... USING duckdb, so the planner hook (router.c) can tell a column-store
 * table from a plain pg_lake Iceberg table: UPDATE and DELETE on a column-store
 * table must be pushdownable as a whole. Returns the registry's oid, or
 * InvalidOid when pg_lake_sync is not installed or not yet updated to 1.17
 * (a new library with an old schema registers nothing).
 */
Oid			lake_sync_column_store_registry(void);

Oid
lake_sync_column_store_registry(void)
{
	Oid			nsp;

	if (!OidIsValid(get_extension_oid("pg_lake_sync", true)))
		return InvalidOid;
	nsp = get_namespace_oid("lake_sync", true);
	if (!OidIsValid(nsp))
		return InvalidOid;
	return get_relname_relid("column_store_tables", nsp);
}

/* run sql (with relid as $1 when valid) on the registry, as superuser */
static void
column_store_exec(const char *sql, Oid relid)
{
	Oid			saveUser;
	int			saveSec;
	Oid			types[1] = {OIDOID};
	Datum		values[1];
	int			rc;

	GetUserIdAndSecContext(&saveUser, &saveSec);
	/* ordinary users have no write right on the registry */
	SetUserIdAndSecContext(BOOTSTRAP_SUPERUSERID, saveSec | SECURITY_LOCAL_USERID_CHANGE);
	if (SPI_connect() != SPI_OK_CONNECT)
		elog(ERROR, "lake_sync: SPI_connect failed");
	if (OidIsValid(relid))
	{
		values[0] = ObjectIdGetDatum(relid);
		rc = SPI_execute_with_args(sql, 1, types, values, NULL, false, 0);
	}
	else
		rc = SPI_execute(sql, false, 0);
	if (rc < 0)
		elog(ERROR, "lake_sync: cannot update lake_sync.column_store_tables");
	SPI_finish();
	SetUserIdAndSecContext(saveUser, saveSec);
}

/* after CREATE TABLE ... USING duckdb: list the new table */
static void
column_store_register(RangeVar *rel)
{
	Oid			relid;

	if (!OidIsValid(lake_sync_column_store_registry()))
		return;
	CommandCounterIncrement();	/* see the new table */
	relid = RangeVarGetRelid(rel, NoLock, true);
	if (!OidIsValid(relid) || !IsPgLakeIcebergForeignTableById(relid))
		return;
	column_store_exec("INSERT INTO lake_sync.column_store_tables (relid) VALUES ($1) "
					  "ON CONFLICT (relid) DO NOTHING", relid);
}

/*
 * after any DROP: remove the rows of tables that no longer exist, before their
 * oid can be reused. Not left to the sql_drop trigger, which does not see the
 * pg_lake tables a DROP TABLE removes.
 */
static void
column_store_forget_dropped(void)
{
	CommandCounterIncrement();
	if (!OidIsValid(lake_sync_column_store_registry()))
		return;
	column_store_exec("DELETE FROM lake_sync.column_store_tables c WHERE NOT EXISTS "
					  "(SELECT 1 FROM pg_catalog.pg_class r WHERE r.oid = c.relid)",
					  InvalidOid);
}

/*
 * 1.18: exact numeric and char(n) on column-store tables.
 *
 * pg_lake stores an unbounded numeric column as double precision, and DuckDB
 * compares char(n) as plain VARCHAR (the stored value keeps its blank padding,
 * so a pushed-down WHERE c = 'xy' matches nothing). For tables created with
 * USING duckdb, and for columns added to them later, an unbounded numeric
 * becomes numeric(P,S), with P and S from pg_lake_table.unbounded_numeric_
 * default_precision / _scale (38 and 9 by default), and char(n) becomes
 * varchar(n). Arrays of either change the same way.
 * lake_sync.column_store_exact_numeric and lake_sync.column_store_char_as_varchar
 * turn each change off.
 *
 * The change is made by a pg_lake utility statement handler. pg_lake turns
 * CREATE TABLE ... USING iceberg (LIKE expanded) and CREATE TABLE ... USING
 * iceberg AS SELECT (columns taken from the query) into CREATE FOREIGN TABLE
 * ... SERVER pg_lake_iceberg and runs its handlers again. This handler is
 * registered after pg_lake_table's (pg_lake_sync is preloaded last), so it is
 * called before them and sees the full column list before pg_lake converts
 * unbounded numerics to double. CTAS inserts the query result afterwards with
 * the usual assignment casts (char to varchar drops the trailing blanks).
 * USING iceberg tables and sync mirrors are not changed.
 */
static bool LakeSyncColumnStoreExactNumeric = true;
static bool LakeSyncColumnStoreCharAsVarchar = true;

/*
 * The table a CREATE TABLE ... USING duckdb [AS] is creating, while it runs.
 * Reset at (sub)transaction abort, so an error never leaves it behind.
 */
static RangeVar *CreatingColumnStore = NULL;

extern bool lake_sync_is_column_store_table(Oid relid);

static bool
same_relation_name(const RangeVar *a, const RangeVar *b)
{
	if (a == NULL || b == NULL || a->relname == NULL || b->relname == NULL ||
		strcmp(a->relname, b->relname) != 0)
		return false;
	/* pg_lake fills in the schema of an unqualified name on the way */
	return a->schemaname == NULL || b->schemaname == NULL ||
		strcmp(a->schemaname, b->schemaname) == 0;
}

/* typmod of numeric(P,S) for pg_lake's unbounded-numeric defaults (as make_numeric_typmod) */
static int32
column_store_numeric_typmod(void)
{
	return ((UnboundedNumericDefaultPrecision << 16) |
			(UnboundedNumericDefaultScale & 0x7ff)) + VARHDRSZ;
}

/*
 * Type a column-store column gets instead of typid/typmod, or InvalidOid to
 * keep it. *isNumeric tells which change it is.
 */
static Oid
column_store_type(Oid typid, int32 typmod, int32 *newmod, bool *isNumeric)
{
	Oid			elem = get_element_type(typid);
	Oid			scalar = OidIsValid(elem) ? elem : typid;
	Oid			result;

	if (scalar == NUMERICOID && typmod == -1 && LakeSyncColumnStoreExactNumeric)
	{
		result = NUMERICOID;
		*newmod = column_store_numeric_typmod();
		*isNumeric = true;
	}
	else if (scalar == BPCHAROID && LakeSyncColumnStoreCharAsVarchar)
	{
		result = VARCHAROID;
		*newmod = typmod;		/* length + VARHDRSZ for both, or -1 */
		*isNumeric = false;
	}
	else
		return InvalidOid;
	return OidIsValid(elem) ? get_array_type(result) : result;
}

static void
column_store_adjust_columns(List *elts, const char *relname)
{
	ListCell   *lc;

	foreach(lc, elts)
	{
		ColumnDef  *cd = (ColumnDef *) lfirst(lc);
		Type		tup;
		int32		typmod = -1;
		int32		newmod = -1;
		bool		isNumeric = false;
		Oid			typid;
		Oid			newtyp;

		if (!IsA(cd, ColumnDef) || cd->typeName == NULL)
			continue;
		/* missing_ok: serial and the like are resolved later, by PostgreSQL */
		tup = LookupTypeName(NULL, cd->typeName, &typmod, true);
		if (!HeapTupleIsValid(tup))
			continue;
		typid = ((Form_pg_type) GETSTRUCT(tup))->oid;
		ReleaseSysCache(tup);

		newtyp = column_store_type(typid, typmod, &newmod, &isNumeric);
		if (!OidIsValid(newtyp))
			continue;
		cd->typeName = makeTypeNameFromOid(newtyp, newmod);
		if (isNumeric)
			ereport(NOTICE,
					(errmsg("column \"%s\" of column-store table \"%s\" is created as %s",
							cd->colname, relname, format_type_with_typemod(newtyp, newmod)),
					 errdetail("Unbounded numeric is stored with the precision and scale of "
							   "pg_lake_table.unbounded_numeric_default_precision and _scale; "
							   "extra fractional digits are rounded, larger values are rejected."),
					 errhint("Set lake_sync.column_store_exact_numeric = off to store it as "
							 "double precision, as before 1.18.")));
		else
			ereport(NOTICE,
					(errmsg("column \"%s\" of column-store table \"%s\" is created as %s",
							cd->colname, relname, format_type_with_typemod(newtyp, newmod)),
					 errdetail("DuckDB compares char(n) as plain text, so its blank padding would "
							   "change comparison results; varchar(n) compares the same in "
							   "PostgreSQL and DuckDB."),
					 errhint("Set lake_sync.column_store_char_as_varchar = off to keep char(n), "
							 "as before 1.18.")));
	}
}

/* pg_lake utility handler; never handles the statement itself */
static bool
column_store_utility_handler(ProcessUtilityParams * params, void *arg)
{
	Node	   *stmt = params->plannedStmt->utilityStmt;

	if (IsA(stmt, CreateForeignTableStmt))
	{
		CreateForeignTableStmt *cfs = (CreateForeignTableStmt *) stmt;

		if (CreatingColumnStore == NULL || cfs->servername == NULL ||
			!IsPgLakeIcebergServerName(cfs->servername) ||
			cfs->base.partbound != NULL ||
			!same_relation_name(cfs->base.relation, CreatingColumnStore))
			return false;
		if (params->readOnlyTree)
			cfs = (CreateForeignTableStmt *) CopyUtilityStmt(params);
		column_store_adjust_columns(cfs->base.tableElts, cfs->base.relation->relname);
	}
	else if (IsA(stmt, AlterTableStmt) && !RecoveryInProgress())
	{
		AlterTableStmt *ats = (AlterTableStmt *) stmt;
		bool		addsColumn = false;
		ListCell   *lc;
		Oid			relid;

		foreach(lc, ats->cmds)
		{
			if (((AlterTableCmd *) lfirst(lc))->subtype == AT_AddColumn)
				addsColumn = true;
		}
		if (!addsColumn || ats->relation == NULL)
			return false;
		relid = RangeVarGetRelid(ats->relation, NoLock, true);
		if (!OidIsValid(relid) || !lake_sync_is_column_store_table(relid))
			return false;
		if (params->readOnlyTree)
			ats = (AlterTableStmt *) CopyUtilityStmt(params);
		foreach(lc, ats->cmds)
		{
			AlterTableCmd *cmd = (AlterTableCmd *) lfirst(lc);

			if (cmd->subtype == AT_AddColumn && cmd->def != NULL && IsA(cmd->def, ColumnDef))
				column_store_adjust_columns(list_make1(cmd->def), ats->relation->relname);
		}
	}
	return false;				/* pg_lake's handlers still run */
}

/*
 * lake_sync.column_store_invalidate(oid): relcache invalidation, so every
 * backend rereads whether a table is listed in lake_sync.column_store_tables
 * after register_column_store / unregister_column_store (1.18).
 */
PG_FUNCTION_INFO_V1(lake_sync_column_store_invalidate);

Datum
lake_sync_column_store_invalidate(PG_FUNCTION_ARGS)
{
	Oid			relid = PG_GETARG_OID(0);

	if (SearchSysCacheExists1(RELOID, ObjectIdGetDatum(relid)))
		CacheInvalidateRelcacheByRelid(relid);
	PG_RETURN_VOID();
}

/* replication slot of a dropped pg_lake_sync, dropped at commit (TopTransactionContext) */
typedef struct DroppedSlot
{
	char	   *name;
	SubTransactionId subid;
} DroppedSlot;

static List *SlotsToDrop = NIL;

static void lake_sync_drop_xact_callback(XactEvent event, void *arg);
static void lake_sync_drop_subxact_callback(SubXactEvent event, SubTransactionId mySubid,
											SubTransactionId parentSubid, void *arg);

typedef struct PendingCreate
{
	Oid			heap;
	char	   *storage;
	Oid			userid;
} PendingCreate;

/* a table queued in lake_sync.pending_resets by rebuild_sync_tables */
typedef struct PendingReset
{
	Oid			heap;
	Oid			userid;
} PendingReset;

void		lake_sync_process_pending_resets(void);

static void lake_sync_process_utility(PlannedStmt *pstmt, const char *queryString,
									  bool readOnlyTree, ProcessUtilityContext context,
									  ParamListInfo params, QueryEnvironment *queryEnv,
									  DestReceiver *dest, QueryCompletion *qc);

void
lake_sync_ddl_init(void)
{
	PrevProcessUtility = ProcessUtility_hook;
	ProcessUtility_hook = lake_sync_process_utility;
	RegisterXactCallback(lake_sync_drop_xact_callback, NULL);
	RegisterSubXactCallback(lake_sync_drop_subxact_callback, NULL);

	DefineCustomBoolVariable("lake_sync.column_store_exact_numeric",
							 "Create unbounded numeric columns of USING duckdb tables as numeric(P,S).",
							 "P and S are pg_lake_table.unbounded_numeric_default_precision and _scale. "
							 "When off, pg_lake stores them as double precision.",
							 &LakeSyncColumnStoreExactNumeric, true,
							 PGC_USERSET, 0, NULL, NULL, NULL);
	DefineCustomBoolVariable("lake_sync.column_store_char_as_varchar",
							 "Create char(n) columns of USING duckdb tables as varchar(n).",
							 "DuckDB compares char(n) as plain text, without PostgreSQL's blank padding.",
							 &LakeSyncColumnStoreCharAsVarchar, true,
							 PGC_USERSET, 0, NULL, NULL, NULL);

	/* registered after pg_lake_table's handlers, so it runs before them */
	RegisterUtilityStatementHandler(column_store_utility_handler, NULL);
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

/* ---- DROP EXTENSION: do not leave the slots and publications behind ----- */

/*
 * DROP EXTENSION pg_lake_sync, or a CASCADE that reaches it (DROP EXTENSION
 * pg_lake_engine / pg_lake_table / pg_extension_base CASCADE, DROP SCHEMA
 * lake_sync CASCADE, DROP OWNED), removes the sql_drop trigger and the
 * lake_sync functions together with the extension, so nothing would drop the
 * per-table replication slots and publications: the slots would hold WAL
 * forever and keep wal_level from being lowered.
 *
 * The hook notes them before the DROP runs. If pg_lake_sync is gone afterwards,
 * it drops the publications at once (transactional) and the slots at
 * pre-commit (not transactional), so ROLLBACK and ROLLBACK TO SAVEPOINT keep
 * both.
 */
/*
 * A pool member's replication_slot_name / publication_name is the shared slot
 * and publication, which slot_pool lists too: note each name once, or the
 * pre-commit drop would wait for (and warn about) a busy slot twice.
 */
static List *
append_unique_name(List *names, const char *name)
{
	ListCell   *lc;

	foreach(lc, names)
	{
		if (strcmp((const char *) lfirst(lc), name) == 0)
			return names;
	}
	return lappend(names, pstrdup(name));
}

static void
collect_sync_objects(List **slots, List **pubs)
{
	MemoryContext outer = CurrentMemoryContext;
	Oid			saveUser;
	int			saveSec;

	GetUserIdAndSecContext(&saveUser, &saveSec);
	SetUserIdAndSecContext(BOOTSTRAP_SUPERUSERID, saveSec | SECURITY_LOCAL_USERID_CHANGE);
	if (SPI_connect() != SPI_OK_CONNECT)
		elog(ERROR, "lake_sync: SPI_connect failed");
	if (SPI_execute("SELECT 1 WHERE to_regclass('lake_sync.sync_tables') IS NOT NULL",
					true, 1) == SPI_OK_SELECT && SPI_processed == 1 &&
		SPI_execute("SELECT replication_slot_name::text, publication_name::text "
					"FROM lake_sync.sync_tables", true, 0) == SPI_OK_SELECT)
	{
		for (uint64 i = 0; i < SPI_processed; i++)
		{
			char	   *slot = SPI_getvalue(SPI_tuptable->vals[i], SPI_tuptable->tupdesc, 1);
			char	   *pub = SPI_getvalue(SPI_tuptable->vals[i], SPI_tuptable->tupdesc, 2);
			MemoryContext old = MemoryContextSwitchTo(outer);

			if (slot != NULL)
				*slots = append_unique_name(*slots, slot);
			if (pub != NULL)
				*pubs = append_unique_name(*pubs, pub);
			MemoryContextSwitchTo(old);
		}
	}
	/*
	 * The shared slot and publication of the slot pool (1.15). Listed on
	 * their own as well: they outlive their last member table.
	 */
	if (SPI_execute("SELECT 1 WHERE to_regclass('lake_sync.slot_pool') IS NOT NULL",
					true, 1) == SPI_OK_SELECT && SPI_processed == 1 &&
		SPI_execute("SELECT slot_name, publication_name FROM lake_sync.slot_pool",
					true, 0) == SPI_OK_SELECT)
	{
		for (uint64 i = 0; i < SPI_processed; i++)
		{
			char	   *slot = SPI_getvalue(SPI_tuptable->vals[i], SPI_tuptable->tupdesc, 1);
			char	   *pub = SPI_getvalue(SPI_tuptable->vals[i], SPI_tuptable->tupdesc, 2);
			MemoryContext old = MemoryContextSwitchTo(outer);

			if (slot != NULL)
				*slots = append_unique_name(*slots, slot);
			if (pub != NULL)
				*pubs = append_unique_name(*pubs, pub);
			MemoryContextSwitchTo(old);
		}
	}
	SPI_finish();
	SetUserIdAndSecContext(saveUser, saveSec);
}

static void
drop_orphaned_sync_objects(List *slots, List *pubs)
{
	ListCell   *lc;
	MemoryContext old;

	if (pubs != NIL)
	{
		Oid			saveUser;
		int			saveSec;

		GetUserIdAndSecContext(&saveUser, &saveSec);
		SetUserIdAndSecContext(BOOTSTRAP_SUPERUSERID, saveSec | SECURITY_LOCAL_USERID_CHANGE);
		if (SPI_connect() != SPI_OK_CONNECT)
			elog(ERROR, "lake_sync: SPI_connect failed");
		foreach(lc, pubs)
			(void) SPI_execute(psprintf("DROP PUBLICATION IF EXISTS %s",
										quote_identifier((const char *) lfirst(lc))),
							   false, 0);
		SPI_finish();
		SetUserIdAndSecContext(saveUser, saveSec);
	}

	old = MemoryContextSwitchTo(TopTransactionContext);
	foreach(lc, slots)
	{
		DroppedSlot *d = palloc(sizeof(DroppedSlot));

		d->name = pstrdup((const char *) lfirst(lc));
		d->subid = GetCurrentSubTransactionId();
		SlotsToDrop = lappend(SlotsToDrop, d);
	}
	MemoryContextSwitchTo(old);
}

/* drop one slot, waiting up to 5 s for a process that still has it acquired */
static void
drop_slot_at_commit(const char *name)
{
	for (int i = 0; i < 50; i++)
	{
		ReplicationSlot *s;
		pid_t		activePid = 0;

		LWLockAcquire(ReplicationSlotControlLock, LW_SHARED);
		s = SearchNamedReplicationSlot(name, false);
		if (s != NULL)
		{
			SpinLockAcquire(&s->mutex);
			activePid = s->active_pid;
			SpinLockRelease(&s->mutex);
		}
		LWLockRelease(ReplicationSlotControlLock);

		if (s == NULL)
			return;				/* already gone */
		if (activePid == 0)
		{
			ReplicationSlotDrop(name, true);
			return;
		}
		CHECK_FOR_INTERRUPTS();
		pg_usleep(100 * 1000L);
	}
	ereport(WARNING,
			(errmsg("lake_sync: replication slot %s is still in use and was not dropped", name),
			 errhint("Drop it with pg_drop_replication_slot() once it is no longer active.")));
}

static void
lake_sync_drop_xact_callback(XactEvent event, void *arg)
{
	switch (event)
	{
		case XACT_EVENT_PRE_COMMIT:
			{
				List	   *slots = SlotsToDrop;
				ListCell   *lc;

				SlotsToDrop = NIL;
				foreach(lc, slots)
					drop_slot_at_commit(((DroppedSlot *) lfirst(lc))->name);
			}
			break;
		case XACT_EVENT_PRE_PREPARE:
			if (SlotsToDrop != NIL)
				ereport(ERROR,
						(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
						 errmsg("cannot PREPARE a transaction that dropped extension pg_lake_sync")));
			break;
		default:
			/* commit, abort, prepare: the list lived in TopTransactionContext */
			SlotsToDrop = NIL;
			CreatingColumnStore = NULL;
			break;
	}
}

static void
lake_sync_drop_subxact_callback(SubXactEvent event, SubTransactionId mySubid,
								SubTransactionId parentSubid, void *arg)
{
	ListCell   *lc;

	if (event == SUBXACT_EVENT_ABORT_SUB)
		CreatingColumnStore = NULL;	/* a failed CREATE TABLE ... USING duckdb */
	if (SlotsToDrop == NIL)
		return;
	if (event == SUBXACT_EVENT_ABORT_SUB)
	{
		/* ROLLBACK TO SAVEPOINT brought the extension back: keep its slots */
		foreach(lc, SlotsToDrop)
		{
			DroppedSlot *d = (DroppedSlot *) lfirst(lc);

			if (d->subid == mySubid)
				SlotsToDrop = foreach_delete_current(SlotsToDrop, lc);
		}
	}
	else if (event == SUBXACT_EVENT_COMMIT_SUB)
	{
		foreach(lc, SlotsToDrop)
		{
			DroppedSlot *d = (DroppedSlot *) lfirst(lc);

			if (d->subid == mySubid)
				d->subid = parentSubid;
		}
	}
}

static void
lake_sync_process_utility(PlannedStmt *pstmt, const char *queryString,
						  bool readOnlyTree, ProcessUtilityContext context,
						  ParamListInfo params, QueryEnvironment *queryEnv,
						  DestReceiver *dest, QueryCompletion *qc)
{
	Node	   *parsetree = pstmt->utilityStmt;
	RangeVar   *syncRel = NULL;
	List	   *dropSlots = NIL;
	List	   *dropPubs = NIL;
	bool		dropCheck = false;
	Oid			alterHeap = InvalidOid;
	Oid			alterMirror = InvalidOid;
	List	   *addCols = NIL;
	List	   *mirrorStmts = NIL;
	bool		installSync = false;

	RangeVar   *duckdbRel = NULL;	/* new column-store table, registered after */
	bool		duckdbIfNotExists = false;
	RangeVar   *columnStoreTarget = NULL;	/* columns adjusted by the pg_lake handler */
	RangeVar   *savedCreating;

	/*
	 * CREATE TABLE ... USING duckdb [AS ...] / (LIKE ...) USING duckdb: a
	 * DuckDB column-store table. pg_lake_table implements it as a pg_lake
	 * Iceberg foreign table (queried and written through DuckDB), so rewrite
	 * the access method to "iceberg" before pg_lake_table's utility handler
	 * sees the statement. This hook runs first because pg_lake_sync is loaded
	 * after pg_lake_engine.
	 */
	if (!RecoveryInProgress() &&
		((IsA(parsetree, CreateStmt) &&
		  is_duckdb_am(((CreateStmt *) parsetree)->accessMethod)) ||
		 (IsA(parsetree, CreateTableAsStmt) &&
		  ((CreateTableAsStmt *) parsetree)->into != NULL &&
		  is_duckdb_am(((CreateTableAsStmt *) parsetree)->into->accessMethod))) &&
		OidIsValid(get_extension_oid("pg_lake_table", true)))
	{
		if (readOnlyTree)
			pstmt = copyObject(pstmt);
		parsetree = pstmt->utilityStmt;
		if (IsA(parsetree, CreateStmt))
		{
			CreateStmt *dcs = (CreateStmt *) parsetree;

			dcs->accessMethod = pstrdup("iceberg");
			duckdbRel = dcs->relation;
			columnStoreTarget = dcs->relation;
			duckdbIfNotExists = dcs->if_not_exists;
		}
		else
		{
			CreateTableAsStmt *ctas = (CreateTableAsStmt *) parsetree;

			ctas->into->accessMethod = pstrdup("iceberg");
			if (ctas->objtype == OBJECT_TABLE)
			{
				duckdbRel = ctas->into->rel;
				columnStoreTarget = ctas->into->rel;
				duckdbIfNotExists = ctas->if_not_exists;
			}
		}
		/* IF NOT EXISTS on a table that is already there registers nothing */
		if (duckdbRel != NULL && duckdbIfNotExists &&
			OidIsValid(RangeVarGetRelid(duckdbRel, NoLock, true)))
			duckdbRel = NULL;
	}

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

	/*
	 * CREATE EXTENSION pg_lake CASCADE also installs pg_lake_sync (DuckDB
	 * 加速功能.md, 创建插件). Only with CASCADE, so a pg_dump restore, which
	 * creates each extension on its own, is left alone.
	 */
	if (IsA(parsetree, CreateExtensionStmt) &&
		strcmp(((CreateExtensionStmt *) parsetree)->extname, "pg_lake") == 0 &&
		!IsBinaryUpgrade && !RecoveryInProgress() &&
		!OidIsValid(get_extension_oid("pg_lake_sync", true)))
	{
		ListCell   *optCell;

		foreach(optCell, ((CreateExtensionStmt *) parsetree)->options)
		{
			DefElem    *opt = (DefElem *) lfirst(optCell);

			if (strcmp(opt->defname, "cascade") == 0 && defGetBoolean(opt))
				installSync = true;
		}
	}

	/* a DROP that may take pg_lake_sync with it: note its slots and publications */
	if (((IsA(parsetree, DropStmt) &&
		  (((DropStmt *) parsetree)->removeType == OBJECT_EXTENSION ||
		   ((DropStmt *) parsetree)->removeType == OBJECT_SCHEMA)) ||
		 IsA(parsetree, DropOwnedStmt)) &&
		!RecoveryInProgress() &&
		OidIsValid(get_extension_oid("pg_lake_sync", true)))
	{
		collect_sync_objects(&dropSlots, &dropPubs);
		dropCheck = true;
	}

	/* restored below; an error resets it in the (sub)transaction abort callback */
	savedCreating = CreatingColumnStore;
	if (columnStoreTarget != NULL)
		CreatingColumnStore = columnStoreTarget;

	if (PrevProcessUtility)
		PrevProcessUtility(pstmt, queryString, readOnlyTree, context,
						   params, queryEnv, dest, qc);
	else
		standard_ProcessUtility(pstmt, queryString, readOnlyTree, context,
								params, queryEnv, dest, qc);

	CreatingColumnStore = savedCreating;

	if (syncRel != NULL)
		queue_pending_create(RangeVarGetRelid(syncRel, NoLock, false));

	if (duckdbRel != NULL)
		column_store_register(duckdbRel);

	if ((IsA(parsetree, DropStmt) || IsA(parsetree, DropOwnedStmt)) &&
		!RecoveryInProgress())
		column_store_forget_dropped();

	if (installSync && OidIsValid(get_extension_oid("pg_lake", true)) &&
		!OidIsValid(get_extension_oid("pg_lake_sync", true)))
	{
		ereport(NOTICE,
				(errmsg("installing required extension \"%s\"", "pg_lake_sync")));
		CommandCounterIncrement();
		if (SPI_connect() != SPI_OK_CONNECT)
			elog(ERROR, "lake_sync: SPI_connect failed");
		if (SPI_execute("CREATE EXTENSION IF NOT EXISTS pg_lake_sync", false, 0) != SPI_OK_UTILITY)
			elog(ERROR, "lake_sync: could not install extension pg_lake_sync");
		SPI_finish();
	}

	if (OidIsValid(alterMirror))
	{
		CommandCounterIncrement();	/* see the new heap columns */
		run_mirror_ddl(list_concat(mirrorStmts,
								   add_column_stmts(alterHeap, alterMirror, addCols)));
	}

	if (dropCheck)
	{
		CommandCounterIncrement();
		if (!OidIsValid(get_extension_oid("pg_lake_sync", true)))
			drop_orphaned_sync_objects(dropSlots, dropPubs);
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

/* ---- sync worker: run the rebuilds queued by rebuild_sync_tables -------- */

/* the queue entry is consumed either way; a failed rebuild leaves the table in ERROR */
static void
finish_pending_reset(Oid heap, bool ok, const char *err)
{
	Oid			types[2] = {OIDOID, TEXTOID};
	Datum		values[2];

	values[0] = ObjectIdGetDatum(heap);
	if (SPI_connect() != SPI_OK_CONNECT)
		elog(ERROR, "lake_sync: SPI_connect failed");
	(void) SPI_execute_with_args("DELETE FROM lake_sync.pending_resets WHERE heap_table_oid = $1",
								 1, types, values, NULL, false, 0);
	if (!ok)
	{
		values[1] = CStringGetTextDatum(psprintf("rebuild_sync_tables: %s",
												 err ? err : "reset failed"));
		(void) SPI_execute_with_args("UPDATE lake_sync.sync_tables SET sync_state = 'ERROR', "
									 "error_message = $2 WHERE heap_table_oid = $1",
									 2, types, values, NULL, false, 0);
	}
	SPI_finish();
}

/*
 * Called by the main worker once per round, after the pending creates. Like
 * those, it blocks while a table is copied. Does nothing on databases whose
 * extension is older than 1.14 (no lake_sync.pending_resets yet).
 */
void
lake_sync_process_pending_resets(void)
{
	MemoryContext ctx = AllocSetContextCreate(TopMemoryContext,
											  "lake_sync pending resets",
											  ALLOCSET_DEFAULT_SIZES);
	List	   *items = NIL;
	ListCell   *lc;

	START_TRANSACTION();
	{
		SPI_connect();
		if (SPI_execute("SELECT 1 WHERE to_regclass('lake_sync.pending_resets') IS NOT NULL",
						true, 1) == SPI_OK_SELECT && SPI_processed == 1)
		{
			/* entries of tables that are no longer synced (drop_sync, DROP TABLE) */
			(void) SPI_execute("DELETE FROM lake_sync.pending_resets p WHERE NOT EXISTS "
							   "(SELECT 1 FROM lake_sync.sync_tables s "
							   "WHERE s.heap_table_oid = p.heap_table_oid)", false, 0);
			if (SPI_execute("SELECT heap_table_oid::int8, userid::int8 "
							"FROM lake_sync.pending_resets ORDER BY queued_at",
							false, 0) == SPI_OK_SELECT)
			{
				for (uint64 i = 0; i < SPI_processed; i++)
				{
					bool		isnull;
					HeapTuple	tup = SPI_tuptable->vals[i];
					TupleDesc	td = SPI_tuptable->tupdesc;
					MemoryContext old = MemoryContextSwitchTo(ctx);
					PendingReset *p = palloc(sizeof(PendingReset));

					p->heap = (Oid) DatumGetInt64(SPI_getbinval(tup, td, 1, &isnull));
					p->userid = (Oid) DatumGetInt64(SPI_getbinval(tup, td, 2, &isnull));
					items = lappend(items, p);
					MemoryContextSwitchTo(old);
				}
			}
		}
		SPI_finish();
	}
	END_TRANSACTION();

	foreach(lc, items)
	{
		PendingReset *p = (PendingReset *) lfirst(lc);

		START_TRANSACTION();
		{
			char	   *err = NULL;
			Oid			qtypes[1] = {OIDOID};
			Datum		qvalues[1];
			bool		queued;

			/*
			 * force_sync may have run the queued reset itself meanwhile
			 * (reset_sync_proc removes the entry): do not rebuild twice.
			 * Read only, so run_task below is still allowed.
			 */
			qvalues[0] = ObjectIdGetDatum(p->heap);
			if (SPI_connect() != SPI_OK_CONNECT)
				elog(ERROR, "lake_sync: SPI_connect failed");
			queued = SPI_execute_with_args("SELECT 1 FROM lake_sync.pending_resets WHERE heap_table_oid = $1",
										   1, qtypes, qvalues, NULL, true, 1) == SPI_OK_SELECT &&
				SPI_processed == 1;
			SPI_finish();

			if (queued)
			{
				bool		ok = lake_sync_run_task("reset", p->heap, NULL, p->userid, &err);

				finish_pending_reset(p->heap, ok, err);
				if (!ok)
					ereport(WARNING,
							(errmsg("lake_sync: rebuild of table %u failed: %s",
									p->heap, err ? err : "unknown error")));
			}
		}
		END_TRANSACTION();
	}

	MemoryContextDelete(ctx);
}
