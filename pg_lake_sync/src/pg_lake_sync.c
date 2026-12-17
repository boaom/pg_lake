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
#include "access/xlog.h"
#include "access/xlog_internal.h"
#include "access/htup_details.h"
#include "access/relation.h"
#include "utils/rel.h"
#include "catalog/pg_type.h"
#include "executor/spi.h"
#include "lib/stringinfo.h"
#include "utils/builtins.h"
#include "utils/array.h"
#include "utils/hsearch.h"
#include "common/hashfn.h"
#include "utils/lsyscache.h"
#include "utils/typcache.h"
#include "utils/guc.h"
#include "utils/snapmgr.h"
#include "utils/pg_lsn.h"
#include "pgstat.h"
#include "postmaster/bgworker.h"
#include "storage/latch.h"
#include "storage/proc.h"
#include "storage/procarray.h"
#include "utils/backend_status.h"

#include "pg_extension_base/base_workers.h"

PG_MODULE_MAGIC;

PG_FUNCTION_INFO_V1(pg_lake_sync_apply_changes);
PG_FUNCTION_INFO_V1(pg_lake_sync_apply_changes_ex);
PG_FUNCTION_INFO_V1(pg_lake_sync_main_worker);
PG_FUNCTION_INFO_V1(pg_lake_sync_advance_slot);
PG_FUNCTION_INFO_V1(pg_lake_sync_wake_worker);

static int	SyncPollIntervalMs = 1000;
static int	SyncBatchSize = 10000;

/* documented pg_lake switches (see DuckDB 加速功能.md, 前置参数配置) */
bool		LakeSyncPgLakeEnabled = true;	/* pg_lake.enabled; also read by router.c */
static bool DuckdbReplication = true;	/* pg_lake_engine.duckdb_replication */
static bool EnableDuckdbFeatures = true;	/* pg_lake_engine.enable_duckdb_features */

void		_PG_init(void);
extern void lake_sync_router_init(void);
extern void lake_sync_ddl_init(void);
extern void lake_sync_process_pending_creates(void);
extern void lake_sync_process_pending_resets(void);

/* application_name of the main sync worker; lake_sync.wake_worker() finds it by this */
#define LAKE_SYNC_WORKER_APPNAME "pg_lake_sync worker"

/* PG 16 renamed pgstat_fetch_stat_local_beentry to pgstat_get_local_beentry_by_index */
#if PG_VERSION_NUM >= 160000
#define lake_sync_local_beentry(i) pgstat_get_local_beentry_by_index(i)
#else
#define lake_sync_local_beentry(i) pgstat_fetch_stat_local_beentry(i)
#endif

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

	DefineCustomBoolVariable("pg_lake.enabled",
							 "Global switch of DuckDB acceleration for synced tables.",
							 "When off, SELECTs are not routed to mirrors and the apply worker "
							 "stops applying changes; changes stay in the replication slots.",
							 &LakeSyncPgLakeEnabled, true,
							 PGC_SIGHUP, 0, NULL, NULL, NULL);
	DefineCustomBoolVariable("pg_lake_engine.duckdb_replication",
							 "Apply changes of synced tables to their DuckDB mirrors.",
							 "When off, the apply worker stops reading the replication slots; "
							 "changes are kept in WAL and applied once it is turned back on.",
							 &DuckdbReplication, true,
							 PGC_SIGHUP, 0, NULL, NULL, NULL);
	DefineCustomBoolVariable("pg_lake_engine.enable_duckdb_features",
							 "Master switch of DuckDB query pushdown.",
							 "When off, pg_lake_table.enable_full_query_pushdown is forced off, so "
							 "queries on mirrors and column-store tables run as plain Foreign Scans.",
							 &EnableDuckdbFeatures, true,
							 PGC_POSTMASTER, 0, NULL, NULL, NULL);

	if (!EnableDuckdbFeatures &&
		GetConfigOption("pg_lake_table.enable_full_query_pushdown", true, false) != NULL)
		SetConfigOption("pg_lake_table.enable_full_query_pushdown", "off",
						PGC_POSTMASTER, PGC_S_OVERRIDE);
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

static uint64
get_u64(Cursor *c)
{
	uint64		hi = get_u32(c);
	uint64		lo = get_u32(c);

	return (hi << 32) | lo;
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
	int32	   *attTypmods;		/* atttypmod, so casts keep char(n), numeric(p,s), ... */
	bool	   *isKey;
	bool	   *onMirror;		/* same-named column exists on the mirror */
	bool	   *carried;		/* sent in changes and written to the mirror */
	char	  **genExpr;		/* stored generated column: its expression */
	int			ngen;			/* generated columns that are on the mirror */
	int			nsent;			/* columns of the last Relation message, -1 before one */
	int		   *sentToAtt;		/* Relation message column -> index here, or -1 */
	char	  **missingVal;		/* fast default (attmissingval) as text, or NULL */
	int			nkeys;
	bool		fullRow;		/* no key: rows are identified by all mirror columns */
	char		replident;		/* pg_class.relreplident of the heap table */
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
					 "       COALESCE(a.attnum = ANY (i.indkey::int2[]), false), "
					 "       EXISTS (SELECT 1 FROM pg_attribute m WHERE m.attrelid = %u "
					 "               AND m.attname = a.attname AND m.attnum > 0 "
					 "               AND NOT m.attisdropped), c.relreplident::text, "
					 "       a.attgenerated::text, pg_get_expr(d.adbin, d.adrelid), "
					 "       a.atttypmod::int4 "
					 "FROM pg_attribute a "
					 "JOIN pg_class c ON c.oid = a.attrelid "
					 /*
					  * The key is what pgoutput sends as the old key: the replica
					  * identity index when one is set, the primary key otherwise.
					  * No key at all means full-row identity (REPLICA IDENTITY FULL).
					  */
					 "LEFT JOIN LATERAL (SELECT x.indkey FROM pg_index x "
					 "                   WHERE x.indrelid = a.attrelid AND x.indisvalid "
					 "                   AND CASE WHEN c.relreplident = 'i' THEN x.indisreplident "
					 "                            ELSE x.indisprimary END "
					 "                   ORDER BY x.indexrelid LIMIT 1) i ON true "
					 "LEFT JOIN pg_attrdef d ON d.adrelid = a.attrelid AND d.adnum = a.attnum "
					 "     AND a.attgenerated = 's' "
					 "WHERE a.attrelid = %u AND a.attnum > 0 AND NOT a.attisdropped "
					 "ORDER BY a.attnum", mirrorOid, heapOid);
	rc = SPI_execute(q.data, true, 0);
	if (rc != SPI_OK_SELECT)
		elog(ERROR, "lake_sync: cannot read attributes of %u", heapOid);

	ri->natts = SPI_processed;
	ri->attNames = MemoryContextAlloc(CurrentMemoryContext, sizeof(char *) * ri->natts);
	ri->attTypes = palloc(sizeof(Oid) * ri->natts);
	ri->attTypmods = palloc(sizeof(int32) * Max(ri->natts, 1));
	ri->isKey = palloc(sizeof(bool) * ri->natts);
	ri->onMirror = palloc(sizeof(bool) * ri->natts);
	ri->carried = palloc(sizeof(bool) * Max(ri->natts, 1));
	ri->genExpr = palloc0(sizeof(char *) * Max(ri->natts, 1));
	ri->nsent = -1;
	for (int i = 0; i < ri->natts; i++)
	{
		bool		isnull;
		HeapTuple	tup = SPI_tuptable->vals[i];
		TupleDesc	td = SPI_tuptable->tupdesc;

		ri->attNames[i] = pstrdup(SPI_getvalue(tup, td, 1));
		ri->attTypes[i] = (Oid) DatumGetInt32(SPI_getbinval(tup, td, 2, &isnull));
		ri->attTypmods[i] = DatumGetInt32(SPI_getbinval(tup, td, 8, &isnull));
		ri->isKey[i] = DatumGetBool(SPI_getbinval(tup, td, 3, &isnull));
		ri->onMirror[i] = DatumGetBool(SPI_getbinval(tup, td, 4, &isnull));
		if (i == 0)
		{
			char	   *replidentStr = SPI_getvalue(tup, td, 5);

			ri->replident = replidentStr ? replidentStr[0] : 'd';
		}
		{
			char	   *gen = SPI_getvalue(tup, td, 6);

			if (gen != NULL && gen[0] == 's')
				ri->genExpr[i] = SPI_getvalue(tup, td, 7);
		}
		if (ri->genExpr[i] != NULL && ri->onMirror[i])
			ri->ngen++;
		ri->carried[i] = ri->onMirror[i] && ri->genExpr[i] == NULL;

		/*
		 * Every column pgoutput sends needs a mirror column. The DDL hook
		 * changes the mirror in the same transaction as the heap, so a missing
		 * one means the mirror was altered directly: fail the table instead of
		 * writing NULLs into the mirror.
		 */
		if (!ri->onMirror[i] && ri->genExpr[i] == NULL)
			ereport(ERROR,
					(errmsg("lake_sync: column %s is missing on mirror %s",
							ri->attNames[i], ri->mirrorQualName),
					 errhint("Restore the mirror column and run lake_sync.resume_sync, or run lake_sync.reset_sync.")));
		if (ri->isKey[i] && ri->genExpr[i] != NULL)
			ereport(ERROR,
					(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
					 errmsg("lake_sync: key column %s is a generated column", ri->attNames[i]),
					 errdetail("Logical decoding does not send generated columns.")));
		if (ri->isKey[i] && !ri->onMirror[i])
			ereport(ERROR,
					(errmsg("lake_sync: key column %s is missing on mirror %s",
							ri->attNames[i], ri->mirrorQualName)));
		if (ri->isKey[i])
			ri->nkeys++;
	}
	ri->fullRow = (ri->nkeys == 0);

	/*
	 * A change decoded before ADD COLUMN ... DEFAULT does not carry the new
	 * column, yet the heap row reads the column's fast default
	 * (attmissingval). Keep that value so such changes write what the heap
	 * shows instead of NULL.
	 */
	ri->missingVal = palloc0(sizeof(char *) * Max(ri->natts, 1));
	{
		Relation	heapRel = relation_open(heapOid, AccessShareLock);
		TupleDesc	desc = RelationGetDescr(heapRel);

		for (int i = 0; i < ri->natts; i++)
		{
			AttrNumber	att = get_attnum(heapOid, ri->attNames[i]);
			bool		isnull;
			Datum		d;

			if (att <= 0 || att > desc->natts || ri->genExpr[i] != NULL ||
				!TupleDescAttr(desc, att - 1)->atthasmissing)
				continue;
			d = getmissingattr(desc, att, &isnull);
			if (!isnull)
			{
				Oid			outFunc;
				bool		isVarlena;

				getTypeOutputInfo(TupleDescAttr(desc, att - 1)->atttypid, &outFunc, &isVarlena);
				ri->missingVal[i] = OidOutputFunctionCall(outFunc, d);
			}
		}
		relation_close(heapRel, AccessShareLock);
	}
	return ri;
}

/* ---- columns of the change stream -------------------------------------- */

/* NUL-terminated string of a pgoutput message */
static char *
get_cstring(Cursor *c)
{
	size_t		avail = (size_t) (c->end - c->p);
	size_t		len = strnlen(c->p, avail);
	char	   *s;

	if (len == avail)
		elog(ERROR, "lake_sync: truncated pgoutput message");
	s = pnstrdup(c->p, len);
	c->p += len + 1;
	return s;
}

/*
 * pgoutput leaves generated and dropped columns out of tuples and names the
 * columns it sends in a Relation message before the first change of the
 * table in a decoding session and after every schema change. Tuple fields
 * are matched to heap columns by these names, not by position.
 *
 * Changes decoded now can predate a DROP or RENAME COLUMN that the heap and
 * the mirror have already gone through:
 *  - every current column found: the others were dropped, ignore them;
 *  - as many columns as now, same types: renamed, match by position;
 *  - anything else cannot be matched safely and fails the batch.
 * Stored generated columns that the publication sends (publish_generated_columns
 * = stored, PostgreSQL 18) are ignored: apply computes them from the heap's
 * expression. They take no part in the matching above.
 */
static void
read_relation(Cursor *c, RelInfo *ri)
{
	int			nsent;
	int			nlive = 0;
	int			nmatched = 0;
	char	  **names;
	Oid		   *types;
	int		   *map;
	bool	   *gensent;		/* sent column is a generated heap column */
	int			ngensent = 0;

	(void) get_u32(c);			/* relation id */
	(void) get_cstring(c);		/* namespace */
	(void) get_cstring(c);		/* relation name */
	(void) get_u8(c);			/* replica identity */
	nsent = get_u16(c);
	names = palloc(sizeof(char *) * Max(nsent, 1));
	types = palloc(sizeof(Oid) * Max(nsent, 1));
	map = palloc(sizeof(int) * Max(nsent, 1));
	gensent = palloc0(sizeof(bool) * Max(nsent, 1));
	for (int j = 0; j < nsent; j++)
	{
		(void) get_u8(c);		/* flags */
		names[j] = get_cstring(c);
		types[j] = (Oid) get_u32(c);
		(void) get_u32(c);		/* typmod */
	}

	for (int i = 0; i < ri->natts; i++)
		if (ri->genExpr[i] == NULL)
			nlive++;
	for (int j = 0; j < nsent; j++)
	{
		map[j] = -1;
		gensent[j] = false;
		for (int i = 0; i < ri->natts; i++)
		{
			if (strcmp(ri->attNames[i], names[j]) != 0)
				continue;
			if (ri->genExpr[i] == NULL)
			{
				map[j] = i;
				nmatched++;
			}
			else
			{
				/* published generated column: computed from the heap's expression */
				gensent[j] = true;
				ngensent++;
			}
			break;
		}
	}
	if (nmatched < nsent - ngensent && nmatched < nlive)
	{
		int			k = 0;

		if (nsent - ngensent != nlive)
			ereport(ERROR,
					(errmsg("lake_sync: cannot match the columns of changes for %s to the current columns",
							ri->mirrorQualName),
					 errhint("Run lake_sync.reset_sync on the table to recopy it.")));
		for (int i = 0; i < ri->natts; i++)
		{
			if (ri->genExpr[i] != NULL)
				continue;
			/* nsent - ngensent == nlive, so this stays within the sent columns */
			while (gensent[k])
				k++;
			if (types[k] != ri->attTypes[i])
				ereport(ERROR,
						(errmsg("lake_sync: cannot match the columns of changes for %s to the current columns",
								ri->mirrorQualName),
						 errdetail("Column %s was renamed or dropped and the types differ.", names[k]),
						 errhint("Run lake_sync.reset_sync on the table to recopy it.")));
			map[k++] = i;
		}
	}
	ri->nsent = nsent;
	ri->sentToAtt = map;
}

/* one tuple of a change, laid out by heap column like RelInfo */
static DecodedTuple *
read_row(Cursor *c, RelInfo *ri)
{
	DecodedTuple *t = read_tuple(c);
	DecodedTuple *r = palloc0(sizeof(DecodedTuple));

	if (ri->nsent < 0)
	{
		/*
		 * No Relation message yet (pgoutput sends one first): heap order,
		 * without generated columns unless the change carries all of them
		 * (publish_generated_columns = stored, PostgreSQL 18). Generated
		 * columns are computed from the heap's expression either way.
		 */
		int			k = 0;
		bool		withGen = (t->natts == ri->natts);

		ri->sentToAtt = palloc(sizeof(int) * Max(ri->natts, 1));
		for (int i = 0; i < ri->natts; i++)
		{
			if (ri->genExpr[i] == NULL)
				ri->sentToAtt[k++] = i;
			else if (withGen)
				ri->sentToAtt[k++] = -1;
		}
		ri->nsent = k;
	}
	if (t->natts != ri->nsent)
		ereport(ERROR,
				(errmsg("lake_sync: change for %s has %d columns, expected %d",
						ri->mirrorQualName, t->natts, ri->nsent),
				 errhint("Run lake_sync.reset_sync on the table to recopy it.")));
	r->natts = ri->natts;
	r->kind = palloc(Max(ri->natts, 1));
	r->val = palloc0(sizeof(char *) * Max(ri->natts, 1));
	memset(r->kind, 'n', Max(ri->natts, 1));
	/* columns the change does not carry (added after it): the heap's fast default */
	for (int i = 0; i < ri->natts; i++)
		if (ri->missingVal[i] != NULL)
		{
			r->kind[i] = 't';
			r->val[i] = ri->missingVal[i];
		}
	for (int j = 0; j < t->natts; j++)
	{
		int			i = ri->sentToAtt[j];

		if (i < 0)
			continue;
		r->kind[i] = t->kind[j];
		r->val[i] = t->val[j];
	}
	return r;
}

/* ---- batching changes per primary key ---------------------------------- */

/*
 * Changes of one batch are merged by primary key (last change wins) and then
 * written to the mirror with one DELETE and one INSERT. Every Iceberg write
 * creates data / delete files, so per-row SQL is far too slow.
 */
typedef struct PendingEntry
{
	char	   *key;			/* hash key, must be first */
	DecodedTuple *tup;			/* new row, or old key tuple when del */
	bool		del;
	int			delta;			/* full-row mode: net copies added (+) or removed (-) */
} PendingEntry;

static uint32
pending_hash(const void *key, Size keysize)
{
	const char *s = *(char *const *) key;

	return hash_bytes((const unsigned char *) s, (int) strlen(s));
}

static int
pending_match(const void *a, const void *b, Size keysize)
{
	return strcmp(*(char *const *) a, *(char *const *) b);
}

static HTAB *
pending_create(void)
{
	HASHCTL		ctl;

	memset(&ctl, 0, sizeof(ctl));
	ctl.keysize = sizeof(char *);
	ctl.entrysize = sizeof(PendingEntry);
	ctl.hash = pending_hash;
	ctl.match = pending_match;
	ctl.hcxt = CurrentMemoryContext;
	return hash_create("lake_sync pending changes", 1024, &ctl,
					   HASH_ELEM | HASH_FUNCTION | HASH_COMPARE | HASH_CONTEXT);
}

/* length-prefixed key values, so ('a|b','c') and ('a','b|c') differ */
static char *
make_key(RelInfo *ri, DecodedTuple *t)
{
	StringInfoData s;

	initStringInfo(&s);
	for (int i = 0; i < ri->natts; i++)
	{
		if (!ri->isKey[i])
			continue;
		if (i >= t->natts || t->kind[i] != 't')
			elog(ERROR, "lake_sync: key column %s missing in change", ri->attNames[i]);
		appendStringInfo(&s, "%zu:%s|", strlen(t->val[i]), t->val[i]);
	}
	return s.data;
}

/*
 * Full-row identity, for tables without a primary key or replica identity
 * index (synced with REPLICA IDENTITY FULL): a change names its row by the
 * values of every mirror column. Duplicate rows are legal, so a batch keeps,
 * per distinct row, the net number of copies added or removed. Multiset
 * arithmetic is order independent, so merging a batch this way is exact.
 */
static void
pending_add_row(HTAB *pending, RelInfo *ri, DecodedTuple *t, int delta)
{
	StringInfoData s;
	char	   *key;
	bool		found;
	PendingEntry *e;

	initStringInfo(&s);
	for (int i = 0; i < ri->natts; i++)
	{
		if (!ri->carried[i])
			continue;
		if (i >= t->natts || t->kind[i] == 'n')
			appendStringInfoString(&s, "N|");
		else if (t->kind[i] == 'u')
			ereport(ERROR,
					(errmsg("lake_sync: unchanged TOAST value for column %s of a table without a primary key",
							ri->attNames[i]),
					 errhint("ALTER TABLE ... REPLICA IDENTITY FULL on the heap table.")));
		else
			appendStringInfo(&s, "%zu:%s|", strlen(t->val[i]), t->val[i]);
	}
	key = s.data;
	e = hash_search(pending, &key, HASH_ENTER, &found);
	if (!found)
	{
		e->tup = t;
		e->del = false;
		e->delta = 0;
	}
	e->delta += delta;
}

static void
pending_set(HTAB *pending, RelInfo *ri, DecodedTuple *t, bool isDelete)
{
	char	   *key;
	bool		found;
	PendingEntry *e;

	if (ri->fullRow)
	{
		pending_add_row(pending, ri, t, isDelete ? -1 : 1);
		return;
	}
	if (!isDelete)
		for (int i = 0; i < ri->natts && i < t->natts; i++)
			if (t->kind[i] == 'u')
				ereport(ERROR,
						(errmsg("lake_sync: unchanged TOAST value for column %s",
								ri->attNames[i]),
						 errhint("ALTER TABLE ... REPLICA IDENTITY FULL on the heap table.")));
	key = make_key(ri, t);
	e = hash_search(pending, &key, HASH_ENTER, &found);
	e->tup = t;
	e->del = isDelete;
}

static Datum
text_array(char **vals, bool *nulls, int n)
{
	Datum	   *d = palloc(sizeof(Datum) * n);
	int			dims[1];
	int			lbs[1];

	dims[0] = n;
	lbs[0] = 1;
	for (int j = 0; j < n; j++)
		d[j] = nulls[j] ? (Datum) 0 : CStringGetTextDatum(vals[j]);
	return PointerGetDatum(construct_md_array(d, nulls, 1, dims, lbs,
											  TEXTOID, -1, false, TYPALIGN_INT));
}

/* SELECT u.c1::t1, ... FROM unnest($1, ...) AS u(c1, ...) */
static void
append_unnest_select(StringInfo sql, RelInfo *ri, bool keysOnly)
{
	bool		withGen = !keysOnly && ri->ngen > 0;
	int			n = 0;

	if (withGen)
	{
		/* generated columns are not in the change stream: compute them as the heap does */
		appendStringInfoString(sql, "SELECT s.*");
		for (int i = 0; i < ri->natts; i++)
			if (ri->genExpr[i] != NULL && ri->onMirror[i])
				appendStringInfo(sql, ", (%s)::%s", ri->genExpr[i],
								 format_type_with_typemod(ri->attTypes[i], ri->attTypmods[i]));
		appendStringInfoString(sql, " FROM (");
	}
	appendStringInfoString(sql, "SELECT ");
	for (int i = 0; i < ri->natts; i++)
	{
		if (keysOnly ? !ri->isKey[i] : !ri->carried[i])
			continue;
		appendStringInfo(sql, "%su.c%d::%s", n ? ", " : "", n + 1,
						 format_type_with_typemod(ri->attTypes[i], ri->attTypmods[i]));
		if (withGen)
			appendStringInfo(sql, " AS %s", quote_identifier(ri->attNames[i]));
		n++;
	}
	appendStringInfoString(sql, " FROM unnest(");
	for (int j = 0; j < n; j++)
		appendStringInfo(sql, "%s$%d", j ? ", " : "", j + 1);
	appendStringInfoString(sql, ") AS u(");
	for (int j = 0; j < n; j++)
		appendStringInfo(sql, "%sc%d", j ? ", " : "", j + 1);
	appendStringInfoChar(sql, ')');
	if (withGen)
		appendStringInfoString(sql, ") s");
}

/* generated mirror columns, appended to an INSERT column list after the carried ones */
static void
append_generated_names(StringInfo sql, RelInfo *ri)
{
	for (int i = 0; i < ri->natts; i++)
		if (ri->genExpr[i] != NULL && ri->onMirror[i])
			appendStringInfo(sql, ", %s", quote_identifier(ri->attNames[i]));
}

static void
run_array_sql(const char *sql, int nargs, Datum *args)
{
	Oid		   *types = palloc(sizeof(Oid) * nargs);
	int			rc;

	for (int j = 0; j < nargs; j++)
		types[j] = TEXTARRAYOID;
	rc = SPI_execute_with_args(sql, nargs, types, args, NULL, false, 0);
	if (rc < 0)
		elog(ERROR, "lake_sync: SPI error %d running: %s", rc, sql);
}

/* column-wise text arrays of the mirror columns of tups; returns the count */
static int
rows_to_arrays(RelInfo *ri, DecodedTuple **tups, int ntups, Datum *args)
{
	char	  **vals = palloc(sizeof(char *) * Max(ntups, 1));
	bool	   *nulls = palloc(sizeof(bool) * Max(ntups, 1));
	int			k = 0;

	for (int i = 0; i < ri->natts; i++)
	{
		if (!ri->carried[i])
			continue;
		for (int j = 0; j < ntups; j++)
		{
			DecodedTuple *t = tups[j];

			if (i < t->natts && t->kind[i] == 't')
			{
				vals[j] = t->val[i];
				nulls[j] = false;
			}
			else
			{
				vals[j] = NULL;
				nulls[j] = true;
			}
		}
		args[k++] = text_array(vals, nulls, ntups);
	}
	return k;
}

/* (SELECT u.c1::t1 AS c1, ... [, u.lake_sync_ord] FROM unnest(...) [WITH ORDINALITY] AS u(...)) */
static void
append_row_values(StringInfo sql, RelInfo *ri, bool withOrd)
{
	int			n = 0;

	appendStringInfoString(sql, "(SELECT ");
	for (int i = 0; i < ri->natts; i++)
	{
		if (!ri->carried[i])
			continue;
		n++;
		appendStringInfo(sql, "%su.c%d::%s AS c%d", n > 1 ? ", " : "", n,
						 format_type_with_typemod(ri->attTypes[i], ri->attTypmods[i]), n);
	}
	if (withOrd)
		appendStringInfoString(sql, ", u.lake_sync_ord");
	appendStringInfoString(sql, " FROM unnest(");
	for (int j = 1; j <= n; j++)
		appendStringInfo(sql, "%s$%d", j > 1 ? ", " : "", j);
	appendStringInfo(sql, ")%s AS u(", withOrd ? " WITH ORDINALITY" : "");
	for (int j = 1; j <= n; j++)
		appendStringInfo(sql, "%sc%d", j > 1 ? ", " : "", j);
	if (withOrd)
		appendStringInfoString(sql, ", lake_sync_ord");
	appendStringInfoString(sql, "))");
}

/* NULL-safe match of every mirror column of alias m against row-values alias v */
static void
append_row_match(StringInfo sql, RelInfo *ri, const char *m, const char *v)
{
	int			n = 0;

	for (int i = 0; i < ri->natts; i++)
	{
		TypeCacheEntry *tc;
		const char *col;

		if (!ri->carried[i])
			continue;
		n++;
		col = quote_identifier(ri->attNames[i]);
		tc = lookup_type_cache(ri->attTypes[i], TYPECACHE_EQ_OPR);
		if (OidIsValid(tc->eq_opr))
			appendStringInfo(sql, "%s%s.%s IS NOT DISTINCT FROM %s.c%d",
							 n > 1 ? " AND " : "", m, col, v, n);
		else
			/* no equality operator (json, point, ...): compare the text forms */
			appendStringInfo(sql, "%s%s.%s::text IS NOT DISTINCT FROM %s.c%d::text",
							 n > 1 ? " AND " : "", m, col, v, n);
	}
}

static void
insert_tuples(RelInfo *ri, DecodedTuple **tups, int ntups)
{
	StringInfoData sql;
	Datum	   *args;
	int			nargs;
	int			n = 0;

	if (ntups == 0)
		return;
	args = palloc(sizeof(Datum) * Max(ri->natts, 1));
	nargs = rows_to_arrays(ri, tups, ntups, args);
	initStringInfo(&sql);
	appendStringInfo(&sql, "INSERT INTO %s (", ri->mirrorQualName);
	for (int i = 0; i < ri->natts; i++)
	{
		if (!ri->carried[i])
			continue;
		appendStringInfo(&sql, "%s%s", n++ ? ", " : "", quote_identifier(ri->attNames[i]));
	}
	append_generated_names(&sql, ri);
	appendStringInfoString(&sql, ") ");
	append_unnest_select(&sql, ri, false);
	run_array_sql(sql.data, nargs, args);
}

/*
 * Write the pending changes of a full-row-identity table. Rows that only
 * gained copies are inserted. Copies of one row cannot be addressed
 * individually in the mirror, so a row that lost copies is counted, every
 * copy of it is deleted, and the surviving number of copies is inserted.
 */
static void
flush_pending_rows(HTAB *pending, RelInfo *ri)
{
	long		n = hash_get_num_entries(pending);
	HASH_SEQ_STATUS st;
	PendingEntry *e;
	PendingEntry **neg;
	DecodedTuple **negTups;
	DecodedTuple **put;
	int64	   *counts;
	int64		nput = 0;
	int64		maxput = 0;
	int			nneg = 0;
	int			nargs = 0;
	Datum	   *args;
	StringInfoData sql;

	if (n == 0)
		return;
	neg = palloc(sizeof(PendingEntry *) * n);
	negTups = palloc(sizeof(DecodedTuple *) * n);
	counts = palloc0(sizeof(int64) * n);
	args = palloc(sizeof(Datum) * Max(ri->natts, 1));
	hash_seq_init(&st, pending);
	while ((e = hash_seq_search(&st)) != NULL)
	{
		if (e->delta < 0)
		{
			negTups[nneg] = e->tup;
			neg[nneg++] = e;
		}
		else
			maxput += e->delta;
	}
	initStringInfo(&sql);

	if (nneg > 0)
	{
		nargs = rows_to_arrays(ri, negTups, nneg, args);
		if (nargs == 0)
			elog(ERROR, "lake_sync: mirror %s shares no column with its heap table",
				 ri->mirrorQualName);

		/* 1. how many copies of each of these rows the mirror holds now */
		appendStringInfoString(&sql,
							   "SELECT v.lake_sync_ord::int8, count(mm.lake_sync_hit)::int8 FROM ");
		append_row_values(&sql, ri, true);
		appendStringInfo(&sql, " v LEFT JOIN (SELECT true AS lake_sync_hit, * FROM %s) mm ON ",
						 ri->mirrorQualName);
		append_row_match(&sql, ri, "mm", "v");
		appendStringInfoString(&sql, " GROUP BY v.lake_sync_ord");
		run_array_sql(sql.data, nargs, args);
		for (uint64 r = 0; r < SPI_processed; r++)
		{
			bool		isnull;
			int64		ord = DatumGetInt64(SPI_getbinval(SPI_tuptable->vals[r],
														  SPI_tuptable->tupdesc, 1, &isnull));
			int64		cnt = DatumGetInt64(SPI_getbinval(SPI_tuptable->vals[r],
														  SPI_tuptable->tupdesc, 2, &isnull));

			if (ord >= 1 && ord <= nneg)
				counts[ord - 1] = cnt;
		}
		for (int j = 0; j < nneg; j++)
		{
			int64		keep = counts[j] + neg[j]->delta;

			if (keep < 0)
			{
				elog(WARNING, "lake_sync: mirror %s held fewer copies of a row than the changes remove; it had diverged from the heap",
					 ri->mirrorQualName);
				keep = 0;
			}
			counts[j] = keep;
			maxput += keep;
		}

		/* 2. remove every copy of these rows */
		resetStringInfo(&sql);
		appendStringInfo(&sql, "DELETE FROM %s mm WHERE EXISTS (SELECT 1 FROM ",
						 ri->mirrorQualName);
		append_row_values(&sql, ri, false);
		appendStringInfoString(&sql, " v WHERE ");
		append_row_match(&sql, ri, "mm", "v");
		appendStringInfoChar(&sql, ')');
		run_array_sql(sql.data, nargs, args);
	}

	/* 3. insert the copies every touched row has after this batch */
	if (maxput == 0)
		return;
	put = palloc(sizeof(DecodedTuple *) * maxput);
	hash_seq_init(&st, pending);
	while ((e = hash_seq_search(&st)) != NULL)
		for (int c = 0; c < e->delta; c++)
			put[nput++] = e->tup;
	for (int j = 0; j < nneg; j++)
		for (int64 c = 0; c < counts[j]; c++)
			put[nput++] = negTups[j];
	insert_tuples(ri, put, (int) nput);
}

/* write all pending changes: one DELETE for every touched key, one INSERT */
static void
flush_pending(HTAB *pending, RelInfo *ri)
{
	long		n = hash_get_num_entries(pending);
	PendingEntry **ents;
	HASH_SEQ_STATUS st;
	PendingEntry *e;
	int			nput = 0;
	int			k = 0;
	int			ncols = 0;
	char	  **vals;
	bool	   *nulls;
	Datum	   *args;
	StringInfoData sql;

	if (n == 0)
		return;
	if (ri->fullRow)
	{
		flush_pending_rows(pending, ri);
		return;
	}
	ents = palloc(sizeof(PendingEntry *) * n);
	hash_seq_init(&st, pending);
	while ((e = hash_seq_search(&st)) != NULL)
	{
		ents[k++] = e;
		if (!e->del)
			nput++;
	}
	vals = palloc(sizeof(char *) * n);
	nulls = palloc(sizeof(bool) * n);
	args = palloc(sizeof(Datum) * ri->natts);
	initStringInfo(&sql);

	/* 1. remove every touched key (UPDATE, DELETE, initial-copy overlap) */
	k = 0;
	appendStringInfo(&sql, "DELETE FROM %s WHERE (", ri->mirrorQualName);
	for (int i = 0; i < ri->natts; i++)
	{
		if (!ri->isKey[i])
			continue;
		for (long j = 0; j < n; j++)
		{
			vals[j] = ents[j]->tup->val[i];
			nulls[j] = false;
		}
		appendStringInfo(&sql, "%s%s", k ? ", " : "", quote_identifier(ri->attNames[i]));
		args[k++] = text_array(vals, nulls, (int) n);
	}
	appendStringInfoString(&sql, ") IN (");
	append_unnest_select(&sql, ri, true);
	appendStringInfoChar(&sql, ')');
	run_array_sql(sql.data, ri->nkeys, args);

	if (nput == 0)
		return;

	/* 2. insert the final version of every surviving row */
	resetStringInfo(&sql);
	appendStringInfo(&sql, "INSERT INTO %s (", ri->mirrorQualName);
	for (int i = 0; i < ri->natts; i++)
	{
		int			m = 0;

		/* generated columns are computed on insert, see append_unnest_select */
		if (!ri->carried[i])
			continue;
		for (long j = 0; j < n; j++)
		{
			DecodedTuple *t = ents[j]->tup;

			if (ents[j]->del)
				continue;
			if (i < t->natts && t->kind[i] == 't')
			{
				vals[m] = t->val[i];
				nulls[m] = false;
			}
			else
			{
				vals[m] = NULL;
				nulls[m] = true;
			}
			m++;
		}
		appendStringInfo(&sql, "%s%s", ncols ? ", " : "", quote_identifier(ri->attNames[i]));
		args[ncols++] = text_array(vals, nulls, nput);
	}
	append_generated_names(&sql, ri);
	appendStringInfoString(&sql, ") ");
	append_unnest_select(&sql, ri, false);
	run_array_sql(sql.data, ncols, args);
}

/* ---- apply_changes(regclass, int) -------------------------------------- */

/* one pgoutput message: the lsn column of its row and its bytes */
typedef struct SyncMsg
{
	uint64		lsn;
	const char *data;
	int			len;
} SyncMsg;

static uint64
parse_lsn_text(const char *s)
{
	uint32		hi,
				lo;

	if (s == NULL || sscanf(s, "%X/%X", &hi, &lo) != 2)
		elog(ERROR, "lake_sync: bad lsn %s", s ? s : "(null)");
	return ((uint64) hi << 32) | lo;
}

static char *
lsn_text(uint64 lsn)
{
	return psprintf("%X/%X", (uint32) (lsn >> 32), (uint32) lsn);
}

/*
 * Replay the pgoutput messages of one table on its mirror. Returns the number
 * of row changes applied; *lastCommit is the end of the last applied commit
 * (the lsn of its Commit message), or 0 when nothing new was applied.
 *
 * Whole transactions that the mirror already holds are skipped: those whose
 * commit record starts below skipLsn (last_sync_lsn: the end of the last
 * applied commit, or the WAL insert position taken under the import's SHARE
 * lock). Comparing the lsn of each message instead loses a row: the first
 * change of a transaction can start exactly where the previous commit ended,
 * i.e. at last_sync_lsn. Relation messages are always read, they name the
 * columns of the changes that follow.
 */
static int64
apply_messages(RelInfo *ri, SyncMsg *msgs, int64 n, uint64 skipLsn, uint64 *lastCommit)
{
	HTAB	   *pending = pending_create();
	int64		applied = 0;
	bool		skipTxn = false;
	StringInfoData q;

	initStringInfo(&q);
	*lastCommit = 0;
	for (int64 r = 0; r < n; r++)
	{
		Cursor		c;
		uint8		msgType;

		if (msgs[r].len <= 0)
			continue;
		c.p = msgs[r].data;
		c.end = c.p + msgs[r].len;
		msgType = get_u8(&c);

		if (msgType == 'B')
		{
			skipTxn = get_u64(&c) < skipLsn;
			continue;
		}
		if (msgType == 'C')
		{
			/* the lsn of a Commit message is the end of its commit record */
			if (!skipTxn && msgs[r].lsn > skipLsn)
				*lastCommit = msgs[r].lsn;
			skipTxn = false;
			continue;
		}
		if (skipTxn && msgType != 'R')
			continue;

		switch (msgType)
		{
			case 'I':
				{
					DecodedTuple *t;

					(void) get_u32(&c);	/* relation id */
					if (get_u8(&c) != 'N')
						elog(ERROR, "lake_sync: bad INSERT message");
					t = read_row(&c, ri);
					pending_set(pending, ri, t, false);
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
						oldT = read_row(&c, ri);
						k = get_u8(&c);
					}
					if (k != 'N')
						elog(ERROR, "lake_sync: bad UPDATE message");
					newT = read_row(&c, ri);

					/*
					 * REPLICA IDENTITY FULL sends the whole old row with its
					 * TOAST values flattened; an unchanged TOAST column of the
					 * new row ('u') takes its value from there.
					 */
					if (oldT)
						for (int ci = 0; ci < newT->natts && ci < oldT->natts; ci++)
							if (newT->kind[ci] == 'u' && oldT->kind[ci] != 'u')
							{
								newT->kind[ci] = oldT->kind[ci];
								newT->val[ci] = oldT->val[ci];
							}
					if (ri->fullRow && oldT == NULL)
						ereport(ERROR,
								(errmsg("lake_sync: UPDATE of a table without a primary key carries no old row"),
								 errhint("ALTER TABLE ... REPLICA IDENTITY FULL on the heap table.")));
					/* key changed: drop the old key first */
					if (oldT)
						pending_set(pending, ri, oldT, true);
					pending_set(pending, ri, newT, false);
					applied++;
					break;
				}
			case 'D':
				{
					DecodedTuple *t;

					(void) get_u32(&c);
					(void) get_u8(&c);	/* 'K' or 'O' */
					t = read_row(&c, ri);
					pending_set(pending, ri, t, true);
					applied++;
					break;
				}
			case 'R':
				/* names the columns of the row changes that follow */
				read_relation(&c, ri);
				break;
			case 'T':
				{
					/* TRUNCATE: write out earlier changes first to keep order */
					flush_pending(pending, ri);
					hash_destroy(pending);
					pending = pending_create();
					resetStringInfo(&q);
					appendStringInfo(&q, "DELETE FROM %s", ri->mirrorQualName);
					SPI_execute(q.data, false, 0);
					applied++;
					break;
				}
			default:
				/* Y, O ... carry no row changes */
				break;
		}
	}

	flush_pending(pending, ri);
	hash_destroy(pending);
	return applied;
}

static bool pool_is_member(Oid heapOid);
static int64 pool_force_round(Oid heapOid, int32 maxChanges, int64 *peekedOut);
static void pool_advance(void);

/*
 * Pull up to max_changes messages from the table's slot and replay them.
 * Returns the number of row changes applied.
 *
 * Atomicity: the slot is read with *_peek_binary_changes, rows are applied and
 * last_sync_lsn is recorded in one transaction. The slot is advanced by a
 * separate transaction (advance_slot) after commit. A crash in between simply
 * replays the batch, whose transactions are then skipped (below last_sync_lsn).
 *
 * A table of the shared slot pool (1.15) is applied by a round of the shared
 * slot instead, see pool_force_round.
 */
static int64
apply_changes_core(Oid heapOid, int32 maxChanges, int64 *peekedOut, char **lastLsnOut)
{
	StringInfoData q;
	int64		applied;
	uint64		skipLsn = 0;
	uint64		lastCommit = 0;
	uint64		nrows;
	int			rc;
	char	   *slot;
	char	   *pub;
	Oid			mirrorOid;
	RelInfo    *ri;
	SyncMsg    *msgs;
	SPITupleTable *tuptable;

	if (lastLsnOut)
		*lastLsnOut = NULL;
	if (pool_is_member(heapOid))
		return pool_force_round(heapOid, maxChanges, peekedOut);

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
		HeapTuple	tup = SPI_tuptable->vals[0];
		TupleDesc	td = SPI_tuptable->tupdesc;

		slot = pstrdup(SPI_getvalue(tup, td, 1));
		pub = pstrdup(SPI_getvalue(tup, td, 2));
		mirrorOid = (Oid) DatumGetInt64(SPI_getbinval(tup, td, 3, &isnull));
		skipLsn = (uint64) DatumGetInt64(SPI_getbinval(tup, td, 4, &isnull));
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
	tuptable = SPI_tuptable;
	msgs = palloc(sizeof(SyncMsg) * Max(nrows, 1));
	for (uint64 r = 0; r < nrows; r++)
	{
		bool		isnull;
		bytea	   *data = DatumGetByteaPP(SPI_getbinval(tuptable->vals[r], tuptable->tupdesc, 2, &isnull));

		msgs[r].lsn = parse_lsn_text(SPI_getvalue(tuptable->vals[r], tuptable->tupdesc, 1));
		msgs[r].data = VARDATA_ANY(data);
		msgs[r].len = (int) VARSIZE_ANY_EXHDR(data);
	}

	applied = apply_messages(ri, msgs, (int64) nrows, skipLsn, &lastCommit);

	/*
	 * Record progress in the same transaction as the mirror writes. The slot
	 * itself is advanced later by pg_lake_sync_advance_slot, only after this
	 * transaction has committed (crash-safe: a replay is idempotent).
	 */
	resetStringInfo(&q);
	if (lastCommit != 0)
		appendStringInfo(&q,
						 "UPDATE lake_sync.sync_tables SET last_sync_lsn = %s::pg_lsn, "
						 "last_sync_time = now(), sync_state = 'ACTIVE', error_message = NULL "
						 "WHERE heap_table_oid = %u",
						 quote_literal_cstr(lsn_text(lastCommit)), heapOid);
	else
		/* nothing to apply: we are caught up, refresh the lag clock */
		appendStringInfo(&q,
						 "UPDATE lake_sync.sync_tables SET last_sync_time = now() "
						 "WHERE heap_table_oid = %u AND sync_state = 'ACTIVE'", heapOid);
	SPI_execute(q.data, false, 0);

	if (peekedOut)
		*peekedOut = (int64) nrows;
	SPI_finish();
	if (lastLsnOut && lastCommit != 0)
		*lastLsnOut = lsn_text(lastCommit);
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

	/*
	 * Logical decoding only reads WAL that has been flushed. With
	 * synchronous_commit = off (or any commit whose WAL the walwriter has not
	 * flushed yet) the caller's just-committed changes are still in the WAL
	 * buffers, the peek returns nothing, and force_sync would stop at once
	 * (peeked = 0) without catching up. Flush everything inserted so far, so
	 * force_sync really waits until the mirror has the caller's changes. This
	 * is a no-op when the WAL is already flushed. Only the force path calls
	 * apply_changes_ex; the background worker keeps polling as before.
	 */
	if (!RecoveryInProgress())
	{
		XLogRecPtr	flushPtr = GetXLogInsertRecPtr();

		/*
		 * If the previous record ended exactly at a page end, the insert position
		 * is already past the next page header (short header, or the long header
		 * on the first page of a segment). That position is not a record boundary
		 * and XLogFlush cannot satisfy it ("xlog flush request ... is not
		 * satisfied"). The previous record ends at the page start, so flush up to
		 * there instead.
		 */
		if (XLogSegmentOffset(flushPtr, wal_segment_size) == SizeOfXLogLongPHD ||
			(XLogSegmentOffset(flushPtr, wal_segment_size) != 0 &&
			 (flushPtr % XLOG_BLCKSZ) == SizeOfXLogShortPHD))
			flushPtr -= flushPtr % XLOG_BLCKSZ;

		XLogFlush(flushPtr);
	}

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

	/* a table of the shared slot pool: move the shared slot to what its rounds recorded */
	if (pool_is_member(heapOid))
	{
		SPI_finish();
		pool_advance();
		PG_RETURN_VOID();
	}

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

/*
 * lake_sync.wake_worker(): set the latch of this database's sync worker so it
 * leaves its poll sleep at once (used by rebuild_sync_tables). Returns false
 * when no worker is running; queued work is then picked up when it starts.
 * Reads the backend status array directly, so it also works for roles that
 * cannot see the worker's application_name in pg_stat_activity.
 */
Datum
pg_lake_sync_wake_worker(PG_FUNCTION_ARGS)
{
	int			n = pgstat_fetch_stat_numbackends();
	bool		woke = false;

	for (int i = 1; i <= n; i++)
	{
		LocalPgBackendStatus *local = lake_sync_local_beentry(i);
		PgBackendStatus *be;
		PGPROC	   *proc;

		if (local == NULL)
			continue;
		be = &local->backendStatus;
		if (be->st_databaseid != MyDatabaseId || be->st_appname == NULL ||
			strcmp(be->st_appname, LAKE_SYNC_WORKER_APPNAME) != 0)
			continue;
		proc = BackendPidGetProc(be->st_procpid);
		if (proc != NULL)
		{
			SetLatch(&proc->procLatch);
			woke = true;
		}
	}
	PG_RETURN_BOOL(woke);
}

/* ---- shared replication slot pool (1.15) ------------------------------- */

/*
 * Pool members share one slot and one publication per database. A round reads
 * the shared slot once and routes every message to its table by relation id
 * (publish_via_partition_root: a partition's changes carry the id of its root;
 * the Relation messages of leaf partitions match no member and are dropped).
 * Each ACTIVE member is applied in its own transaction; the messages of the
 * others (PAUSED, ERROR, INITIALIZING, owned by force_sync / reset_sync, or
 * failed this round) go to lake_sync.change_spool and are applied first once
 * the table is applied again. The round records how far it got
 * (slot_pool.consumed_lsn) and only after that commit moves the shared slot.
 * Every table keeps its own last_sync_lsn, so a replayed round is idempotent;
 * spool_lsn keeps a replay from spooling a transaction twice.
 */

#define LAKE_SYNC_POOL_LOCK_CLASS 0x4C4B535A	/* "LKSZ", lake_sync.pool_lock_key() */

#define LEGACY_LIST_SQL \
	"SELECT heap_table_oid::int8 FROM lake_sync.sync_tables WHERE sync_state = 'ACTIVE'"
#define LEGACY_LIST_POOL_SQL \
	"SELECT s.heap_table_oid::int8 FROM lake_sync.sync_tables s WHERE s.sync_state = 'ACTIVE' " \
	"AND NOT EXISTS (SELECT 1 FROM lake_sync.slot_pool p WHERE p.slot_name = s.replication_slot_name)"

typedef struct PoolMember
{
	Oid			heap;
	char		state;			/* first letter of sync_state when the round started */
	uint64		skipLsn;		/* transactions starting below this are applied or spooled */
	SyncMsg    *msgs;			/* this round's messages of the table */
	int64		nmsgs;
	int64		cap;
	int64		txn;			/* last transaction that added its Begin message */
	bool		spool;			/* keep this round's messages in change_spool */
} PoolMember;

typedef struct PoolRound
{
	char	   *slot;
	char	   *pub;
	int			nmembers;
	PoolMember *members;		/* sorted by heap oid */
	int64		peeked;
	uint64		endLsn;			/* end of the last commit read, 0 if none */
	MemoryContext keep;			/* outlives the transactions of the round */
} PoolRound;

static void
pool_locktag(LOCKTAG *tag)
{
	SET_LOCKTAG_ADVISORY(*tag, MyDatabaseId, LAKE_SYNC_POOL_LOCK_CLASS, 0, 1);
}

/* SPI must be connected; false on databases older than 1.15 */
static bool
pool_catalog_exists(void)
{
	return SPI_execute("SELECT 1 WHERE to_regclass('lake_sync.slot_pool') IS NOT NULL",
					   false, 1) == SPI_OK_SELECT && SPI_processed == 1;
}

static bool
pool_is_member(Oid heapOid)
{
	bool		member = false;

	if (SPI_connect() != SPI_OK_CONNECT)
		elog(ERROR, "lake_sync: SPI_connect failed");
	if (pool_catalog_exists())
	{
		char	   *q = psprintf("SELECT 1 FROM lake_sync.sync_tables s "
								 "JOIN lake_sync.slot_pool p ON p.slot_name = s.replication_slot_name "
								 "WHERE s.heap_table_oid = %u", heapOid);

		member = SPI_execute(q, false, 1) == SPI_OK_SELECT && SPI_processed == 1;
	}
	SPI_finish();
	return member;
}

static PoolMember *
pool_find(PoolRound *pr, Oid rel)
{
	int			lo = 0;
	int			hi = pr->nmembers - 1;

	while (lo <= hi)
	{
		int			mid = lo + (hi - lo) / 2;
		Oid			h = pr->members[mid].heap;

		if (h == rel)
			return &pr->members[mid];
		if (h < rel)
			lo = mid + 1;
		else
			hi = mid - 1;
	}
	return NULL;
}

static void
pool_add(PoolRound *pr, PoolMember *m, const SyncMsg *msg)
{
	if (m->nmsgs == m->cap)
	{
		m->cap = m->cap ? m->cap * 2 : 64;
		if (m->msgs)
			m->msgs = repalloc(m->msgs, sizeof(SyncMsg) * m->cap);
		else
			m->msgs = MemoryContextAlloc(pr->keep, sizeof(SyncMsg) * m->cap);
	}
	m->msgs[m->nmsgs++] = *msg;
}

/* route one message of the transaction whose Begin is rows[begin] to member m */
static void
pool_route(PoolRound *pr, PoolMember *m, SyncMsg *rows, int64 begin, uint64 finalLsn,
		   int64 txn, const SyncMsg *msg, bool isRelation,
		   PoolMember **touched, int *ntouched)
{
	if (begin < 0 || finalLsn < m->skipLsn)
	{
		/* the table has this transaction already: keep only the column names */
		if (isRelation)
			pool_add(pr, m, msg);
		return;
	}
	if (m->txn != txn)
	{
		m->txn = txn;
		pool_add(pr, m, &rows[begin]);
		touched[(*ntouched)++] = m;
	}
	pool_add(pr, m, msg);
}

/*
 * Read the pool, its members and the next batch of the shared slot, and route
 * the messages to the members. Runs in a transaction; false when this
 * database has no usable pool yet.
 */
static bool
pool_read(PoolRound *pr, int32 maxChanges)
{
	MemoryContext keep = pr->keep;
	StringInfoData q;
	SyncMsg    *rows;
	uint64		nrows;
	SPITupleTable *tt;
	PoolMember **touched;
	int			ntouched = 0;
	int64		txn = 0;
	int64		begin = -1;
	uint64		finalLsn = 0;
	uint64		uptoLsn = 0;

	if (SPI_connect() != SPI_OK_CONNECT)
		elog(ERROR, "lake_sync: SPI_connect failed");
	/*
	 * The peek reads up to this position. Every transaction whose commit
	 * record starts below it is read, unless max_changes cuts the peek short.
	 * It is taken before the members are read: a table that joins the
	 * publication after that commits its changes above this position, so none
	 * of them can be skipped by this round.
	 */
	if (SPI_execute("SELECT (pg_current_wal_flush_lsn() - '0/0'::pg_lsn)::int8", true, 1) != SPI_OK_SELECT ||
		SPI_processed != 1)
		elog(ERROR, "lake_sync: cannot read the WAL flush position");
	{
		bool		isnull;

		uptoLsn = (uint64) DatumGetInt64(SPI_getbinval(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 1, &isnull));
	}
	if (!pool_catalog_exists() ||
		SPI_execute("SELECT p.slot_name, p.publication_name FROM lake_sync.slot_pool p "
					"JOIN pg_replication_slots s ON s.slot_name = p.slot_name "
					"WHERE s.database = current_database() ORDER BY p.slot_name LIMIT 1",
					false, 1) != SPI_OK_SELECT || SPI_processed != 1)
	{
		SPI_finish();
		return false;
	}
	pr->slot = MemoryContextStrdup(keep, SPI_getvalue(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 1));
	pr->pub = MemoryContextStrdup(keep, SPI_getvalue(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 2));

	initStringInfo(&q);
	appendStringInfo(&q,
					 "SELECT heap_table_oid::int8, sync_state, "
					 "(GREATEST(COALESCE(last_sync_lsn, '0/0'), COALESCE(spool_lsn, '0/0')) - '0/0'::pg_lsn)::int8 "
					 "FROM lake_sync.sync_tables WHERE replication_slot_name = %s "
					 "ORDER BY heap_table_oid", quote_literal_cstr(pr->slot));
	if (SPI_execute(q.data, false, 0) != SPI_OK_SELECT)
		elog(ERROR, "lake_sync: cannot read the members of slot %s", pr->slot);
	pr->nmembers = (int) SPI_processed;
	pr->members = MemoryContextAllocZero(keep, sizeof(PoolMember) * Max(pr->nmembers, 1));
	for (int i = 0; i < pr->nmembers; i++)
	{
		bool		isnull;
		HeapTuple	tup = SPI_tuptable->vals[i];
		TupleDesc	td = SPI_tuptable->tupdesc;
		char	   *st = SPI_getvalue(tup, td, 2);
		PoolMember *m = &pr->members[i];

		m->heap = (Oid) DatumGetInt64(SPI_getbinval(tup, td, 1, &isnull));
		m->state = st ? st[0] : 'E';
		m->skipLsn = (uint64) DatumGetInt64(SPI_getbinval(tup, td, 3, &isnull));
	}

	/* peek (do not consume) the next batch; a peek returns whole transactions */
	resetStringInfo(&q);
	appendStringInfo(&q,
					 "SELECT (lsn - '0/0'::pg_lsn)::int8, data FROM pg_logical_slot_peek_binary_changes("
					 "%s, %s::pg_lsn, %d, 'proto_version', '1', 'publication_names', %s)",
					 quote_literal_cstr(pr->slot), quote_literal_cstr(lsn_text(uptoLsn)),
					 maxChanges, quote_literal_cstr(pr->pub));
	if (SPI_execute(q.data, false, 0) != SPI_OK_SELECT)
		elog(ERROR, "lake_sync: cannot peek slot %s", pr->slot);
	nrows = SPI_processed;
	tt = SPI_tuptable;
	pr->peeked = (int64) nrows;
	rows = MemoryContextAlloc(keep, sizeof(SyncMsg) * Max(nrows, 1));
	for (uint64 r = 0; r < nrows; r++)
	{
		bool		isnull;
		bytea	   *d = DatumGetByteaPP(SPI_getbinval(tt->vals[r], tt->tupdesc, 2, &isnull));
		int			len = (int) VARSIZE_ANY_EXHDR(d);
		char	   *buf = MemoryContextAlloc(keep, Max(len, 1));

		memcpy(buf, VARDATA_ANY(d), len);
		rows[r].lsn = (uint64) DatumGetInt64(SPI_getbinval(tt->vals[r], tt->tupdesc, 1, &isnull));
		rows[r].data = buf;
		rows[r].len = len;
	}

	touched = palloc(sizeof(PoolMember *) * Max(pr->nmembers, 1));
	for (uint64 r = 0; r < nrows; r++)
	{
		SyncMsg    *msg = &rows[r];
		Cursor		c;
		uint8		type;

		if (msg->len <= 0)
			continue;
		c.p = msg->data;
		c.end = c.p + msg->len;
		type = get_u8(&c);
		switch (type)
		{
			case 'B':
				txn++;
				begin = (int64) r;
				finalLsn = get_u64(&c);
				ntouched = 0;
				break;
			case 'C':
				for (int i = 0; i < ntouched; i++)
					pool_add(pr, touched[i], msg);
				ntouched = 0;
				begin = -1;
				pr->endLsn = msg->lsn;
				break;
			case 'R':
			case 'I':
			case 'U':
			case 'D':
				{
					PoolMember *m = pool_find(pr, (Oid) get_u32(&c));

					if (m != NULL)
						pool_route(pr, m, rows, begin, finalLsn, txn, msg, type == 'R',
								   touched, &ntouched);
					break;
				}
			case 'T':
				{
					uint32		nrel = get_u32(&c);

					(void) get_u8(&c);	/* options */
					for (uint32 k = 0; k < nrel; k++)
					{
						PoolMember *m = pool_find(pr, (Oid) get_u32(&c));

						if (m != NULL)
							pool_route(pr, m, rows, begin, finalLsn, txn, msg, false,
									   touched, &ntouched);
					}
					break;
				}
			default:
				/* Y, O ... */
				break;
		}
	}

	/*
	 * The peek stopped at uptoLsn, not at max_changes. Every transaction whose
	 * commit starts below uptoLsn has been read, including those that touch no
	 * member (pgoutput sends nothing for them). Ending the round there lets the
	 * shared slot move past WAL written only to unsynced tables, which it
	 * would otherwise retain for ever.
	 */
	if (nrows < (uint64) maxChanges)
		pr->endLsn = Max(pr->endLsn, uptoLsn);
	SPI_finish();
	return true;
}

/*
 * Apply the spooled and this round's messages of one member in the current
 * transaction. false (nothing done) when the table is not ACTIVE any more;
 * the caller then spools the round's messages.
 */
static bool
pool_apply_member(PoolRound *pr, PoolMember *m, int64 *appliedOut)
{
	StringInfoData q;
	bool		isnull;
	char	   *st;
	Oid			mirrorOid;
	uint64		skipLsn;
	uint64		lastCommit = 0;
	uint64		newLsn;
	uint64		nsp;
	SPITupleTable *sp;
	int64		total;
	int64		k = 0;
	int64		applied = 0;

	*appliedOut = 0;
	if (SPI_connect() != SPI_OK_CONNECT)
		elog(ERROR, "lake_sync: SPI_connect failed");
	initStringInfo(&q);
	appendStringInfo(&q,
					 "SELECT sync_state, mirror_table_oid::int8, "
					 "(COALESCE(last_sync_lsn, '0/0') - '0/0'::pg_lsn)::int8 "
					 "FROM lake_sync.sync_tables WHERE heap_table_oid = %u "
					 "AND replication_slot_name = %s", m->heap, quote_literal_cstr(pr->slot));
	if (SPI_execute(q.data, false, 1) != SPI_OK_SELECT || SPI_processed != 1)
	{
		SPI_finish();
		return false;
	}
	st = SPI_getvalue(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 1);
	if (st == NULL || strcmp(st, "ACTIVE") != 0)
	{
		SPI_finish();
		return false;
	}
	mirrorOid = (Oid) DatumGetInt64(SPI_getbinval(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 2, &isnull));
	skipLsn = (uint64) DatumGetInt64(SPI_getbinval(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 3, &isnull));

	resetStringInfo(&q);
	appendStringInfo(&q,
					 "SELECT (lsn - '0/0'::pg_lsn)::int8, data FROM lake_sync.change_spool "
					 "WHERE heap_table_oid = %u ORDER BY seq", m->heap);
	if (SPI_execute(q.data, false, 0) != SPI_OK_SELECT)
		elog(ERROR, "lake_sync: cannot read the spooled changes of table %u", m->heap);
	nsp = SPI_processed;
	sp = SPI_tuptable;
	total = (int64) nsp + m->nmsgs;
	if (total > 0)
	{
		SyncMsg    *msgs = palloc(sizeof(SyncMsg) * total);

		for (uint64 r = 0; r < nsp; r++)
		{
			bytea	   *d = DatumGetByteaPP(SPI_getbinval(sp->vals[r], sp->tupdesc, 2, &isnull));

			msgs[k].lsn = (uint64) DatumGetInt64(SPI_getbinval(sp->vals[r], sp->tupdesc, 1, &isnull));
			msgs[k].data = VARDATA_ANY(d);
			msgs[k].len = (int) VARSIZE_ANY_EXHDR(d);
			k++;
		}
		for (int64 r = 0; r < m->nmsgs; r++)
			msgs[k++] = m->msgs[r];
		applied = apply_messages(load_relinfo(m->heap, mirrorOid), msgs, total, skipLsn, &lastCommit);
	}

	/*
	 * Every transaction of the table that ends at or below the end of this
	 * round is in the mirror now: those of the round were read in full, older
	 * ones were applied or spooled by earlier rounds.
	 */
	newLsn = Max(lastCommit, pr->endLsn);
	if (nsp > 0)
	{
		resetStringInfo(&q);
		appendStringInfo(&q, "DELETE FROM lake_sync.change_spool WHERE heap_table_oid = %u", m->heap);
		SPI_execute(q.data, false, 0);
	}
	resetStringInfo(&q);
	appendStringInfoString(&q,
						   "UPDATE lake_sync.sync_tables SET last_sync_time = now(), "
						   "spool_lsn = NULL, error_message = NULL");
	if (newLsn > 0)
		appendStringInfo(&q,
						 ", last_sync_lsn = GREATEST(COALESCE(last_sync_lsn, '0/0'), %s::pg_lsn)",
						 quote_literal_cstr(lsn_text(newLsn)));
	appendStringInfo(&q, " WHERE heap_table_oid = %u", m->heap);
	SPI_execute(q.data, false, 0);
	SPI_finish();
	*appliedOut = applied;
	return true;
}

/* keep the messages of the members marked spool; record the end of the round */
static void
pool_write_spool(PoolRound *pr)
{
	Oid			types[2];
	StringInfoData q;

	types[0] = TEXTARRAYOID;
	types[1] = get_array_type(BYTEAOID);
	if (SPI_connect() != SPI_OK_CONNECT)
		elog(ERROR, "lake_sync: SPI_connect failed");
	initStringInfo(&q);
	for (int i = 0; i < pr->nmembers; i++)
	{
		PoolMember *m = &pr->members[i];
		uint64		lastC = 0;
		Datum	   *ls;
		Datum	   *ds;
		Datum		args[2];

		if (!m->spool || m->nmsgs == 0)
			continue;
		for (int64 j = 0; j < m->nmsgs; j++)
			if (m->msgs[j].len > 0 && m->msgs[j].data[0] == 'C')
				lastC = m->msgs[j].lsn;
		if (lastC == 0)
			continue;			/* only column names of transactions it has */
		ls = palloc(sizeof(Datum) * m->nmsgs);
		ds = palloc(sizeof(Datum) * m->nmsgs);
		for (int64 j = 0; j < m->nmsgs; j++)
		{
			bytea	   *b = palloc(VARHDRSZ + m->msgs[j].len);

			SET_VARSIZE(b, VARHDRSZ + m->msgs[j].len);
			memcpy(VARDATA(b), m->msgs[j].data, m->msgs[j].len);
			ds[j] = PointerGetDatum(b);
			ls[j] = CStringGetTextDatum(lsn_text(m->msgs[j].lsn));
		}
		args[0] = PointerGetDatum(construct_array(ls, (int) m->nmsgs, TEXTOID, -1, false, TYPALIGN_INT));
		args[1] = PointerGetDatum(construct_array(ds, (int) m->nmsgs, BYTEAOID, -1, false, TYPALIGN_INT));
		resetStringInfo(&q);
		appendStringInfo(&q,
						 "INSERT INTO lake_sync.change_spool (heap_table_oid, lsn, data) "
						 "SELECT %u, u.l::pg_lsn, u.d FROM unnest($1, $2) WITH ORDINALITY AS u(l, d, o) "
						 "WHERE EXISTS (SELECT 1 FROM lake_sync.sync_tables s WHERE s.heap_table_oid = %u) "
						 "ORDER BY u.o", m->heap, m->heap);
		if (SPI_execute_with_args(q.data, 2, types, args, NULL, false, 0) < 0)
			elog(ERROR, "lake_sync: cannot spool the changes of table %u", m->heap);
		resetStringInfo(&q);
		appendStringInfo(&q,
						 "UPDATE lake_sync.sync_tables SET spool_lsn = "
						 "GREATEST(COALESCE(spool_lsn, '0/0'), %s::pg_lsn) WHERE heap_table_oid = %u",
						 quote_literal_cstr(lsn_text(lastC)), m->heap);
		SPI_execute(q.data, false, 0);
	}
	if (pr->endLsn > 0)
	{
		resetStringInfo(&q);
		appendStringInfo(&q,
						 "UPDATE lake_sync.slot_pool SET consumed_lsn = "
						 "GREATEST(COALESCE(consumed_lsn, '0/0'), %s::pg_lsn) WHERE slot_name = %s",
						 quote_literal_cstr(lsn_text(pr->endLsn)), quote_literal_cstr(pr->slot));
		SPI_execute(q.data, false, 0);
	}
	SPI_finish();
}

/*
 * Move the shared slot to the end of the last recorded round. Runs in its own
 * transaction after the round committed; holds the pool lock so that no
 * round has the slot acquired meanwhile.
 */
static void
pool_advance(void)
{
	LOCKTAG		tag;

	pool_locktag(&tag);
	(void) LockAcquire(&tag, ExclusiveLock, false, false);	/* until commit */
	if (SPI_connect() != SPI_OK_CONNECT)
		elog(ERROR, "lake_sync: SPI_connect failed");
	if (pool_catalog_exists())
		SPI_execute("SELECT pg_replication_slot_advance(p.slot_name, p.consumed_lsn) "
					"FROM lake_sync.slot_pool p JOIN pg_replication_slots s ON s.slot_name = p.slot_name "
					"WHERE s.database = current_database() AND p.consumed_lsn IS NOT NULL "
					"AND p.consumed_lsn > s.confirmed_flush_lsn", false, 0);
	SPI_finish();
}

/*
 * force_sync / apply_changes of a pool table: one round in the caller's
 * transaction. The table itself is applied (its spool first); the messages of
 * every other member are spooled, the sync worker applies them. The caller
 * (force_sync_proc) holds the table's lock and calls advance_slot after it
 * committed.
 */
static int64
pool_force_round(Oid heapOid, int32 maxChanges, int64 *peekedOut)
{
	PoolRound	pr;
	LOCKTAG		tag;
	int64		applied = 0;

	memset(&pr, 0, sizeof(pr));
	pr.keep = CurrentMemoryContext;
	if (peekedOut)
		*peekedOut = 0;
	pool_locktag(&tag);
	(void) LockAcquire(&tag, ExclusiveLock, false, false);	/* until commit */
	if (!pool_read(&pr, maxChanges))
		return 0;
	for (int i = 0; i < pr.nmembers; i++)
	{
		PoolMember *m = &pr.members[i];

		if (m->heap == heapOid && m->state == 'A' && pool_apply_member(&pr, m, &applied))
			continue;
		m->spool = true;
	}
	pool_write_spool(&pr);
	if (peekedOut)
		*peekedOut = pr.peeked;
	return applied;
}

/* the sync worker's round of the shared slot */
static void
pool_worker_round(MemoryContext ctx)
{
	PoolRound	pr;
	LOCKTAG		tag;
	volatile bool have = false;

	memset(&pr, 0, sizeof(pr));
	pr.keep = ctx;
	pool_locktag(&tag);
	(void) LockAcquire(&tag, ExclusiveLock, true, false);	/* session: the round commits several times */

	PG_TRY(3);
	{
		START_TRANSACTION();
		{
			have = pool_read(&pr, SyncBatchSize);
		}
		END_TRANSACTION();

		if (have)
		{
			for (int i = 0; i < pr.nmembers; i++)
			{
				PoolMember *m = &pr.members[i];
				MemoryContext memberOuter = CurrentMemoryContext;
				volatile bool done = false;
				volatile bool released = false;

				/* not ACTIVE, or a force_sync / reset_sync owns it: keep its changes */
				if (m->state != 'A' || !lake_sync_try_table_lock(m->heap))
				{
					m->spool = true;
					continue;
				}
				PG_TRY(2);
				{
					START_TRANSACTION();
					{
						int64		applied;

						done = pool_apply_member(&pr, m, &applied);
						if (done)
							sync_acl_for_table(m->heap);
					}
					END_TRANSACTION();
				}
				PG_CATCH(2);
				{
					ErrorData  *edata;

					MemoryContextSwitchTo(memberOuter);
					edata = CopyErrorData();
					FlushErrorState();
					done = false;
					lake_sync_release_table_lock(m->heap);
					released = true;
					mark_table_error(m->heap, edata->message);
					FreeErrorData(edata);
				}
				PG_END_TRY(2);
				if (!released)
					lake_sync_release_table_lock(m->heap);
				/* failed or no longer ACTIVE: its changes go to the spool */
				if (!done)
					m->spool = true;
			}

			START_TRANSACTION();
			{
				pool_write_spool(&pr);
			}
			END_TRANSACTION();

			/* everything up to consumed_lsn is in a mirror or the spool now */
			START_TRANSACTION();
			{
				pool_advance();
			}
			END_TRANSACTION();
		}
	}
	PG_CATCH(3);
	{
		(void) LockRelease(&tag, ExclusiveLock, true);
		PG_RE_THROW();
	}
	PG_END_TRY(3);
	(void) LockRelease(&tag, ExclusiveLock, true);
}

Datum
pg_lake_sync_main_worker(PG_FUNCTION_ARGS)
{
	MemoryContext workerCtx = AllocSetContextCreate(TopMemoryContext,
													"lake_sync worker",
													ALLOCSET_DEFAULT_SIZES);

	/* a fixed name, so rebuild_sync_tables can find and wake this worker */
	pgstat_report_appname(LAKE_SYNC_WORKER_APPNAME);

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

		/* tables queued by rebuild_sync_tables: rebuild their mirrors */
		{
			MemoryContext resetOuter = CurrentMemoryContext;

			PG_TRY();
			{
				lake_sync_process_pending_resets();
			}
			PG_CATCH();
			{
				ErrorData  *resetErr;

				MemoryContextSwitchTo(resetOuter);
				resetErr = CopyErrorData();
				FlushErrorState();
				ereport(WARNING,
						(errmsg("lake_sync: processing pending rebuilds failed: %s",
								resetErr->message)));
				FreeErrorData(resetErr);
			}
			PG_END_TRY();
		}

		/*
		 * pg_lake.enabled = off or pg_lake_engine.duckdb_replication = off: do
		 * not read the replication slots. Changes stay in WAL and are applied
		 * once both switches are back on (both are PGC_SIGHUP).
		 */
		if (!LakeSyncPgLakeEnabled || !DuckdbReplication)
		{
			LightSleep(SyncPollIntervalMs);
			continue;
		}

		/* tables of the shared slot pool (1.15): one read of the shared slot */
		{
			MemoryContext poolOuter = CurrentMemoryContext;

			PG_TRY();
			{
				pool_worker_round(workerCtx);
			}
			PG_CATCH();
			{
				ErrorData  *poolErr;

				MemoryContextSwitchTo(poolOuter);
				poolErr = CopyErrorData();
				FlushErrorState();
				ereport(WARNING,
						(errmsg("lake_sync: shared replication slot round failed: %s",
								poolErr->message)));
				FreeErrorData(poolErr);
			}
			PG_END_TRY();
		}

		/* list the tables that need applying */
		START_TRANSACTION();
		{
			SPI_connect();
			if (SPI_execute(pool_catalog_exists() ? LEGACY_LIST_POOL_SQL : LEGACY_LIST_SQL,
							true, 0) == SPI_OK_SELECT)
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
			bool		released = false;

			/* a force_sync / reset_sync owns this table right now: skip it this round */
			if (!lake_sync_try_table_lock(heapOid))
				continue;

			/* (2): START_TRANSACTION uses PG_TRY itself, avoid -Wshadow */
			PG_TRY(2);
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
			PG_CATCH(2);
			{
				ErrorData  *edata;

				MemoryContextSwitchTo(outer);
				edata = CopyErrorData();
				FlushErrorState();
				/* session locks survive abort: release before anything else can throw */
				lake_sync_release_table_lock(heapOid);
				released = true;
				mark_table_error(heapOid, edata->message);
				FreeErrorData(edata);
			}
			PG_END_TRY(2);

			/*
			 * Not "continue" in PG_CATCH: PG_TRY is a do-while, so continue would
			 * only leave it, fall through to here and release the lock twice
			 * (WARNING: you don't own a lock of type ExclusiveLock).
			 */
			if (!released)
				lake_sync_release_table_lock(heapOid);
		}

		LightSleep(SyncPollIntervalMs);
	}

	PG_RETURN_POINTER(NULL);
}
