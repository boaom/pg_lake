/*
 * router.c
 *
 * M3: automatic routing. A planner_hook that, for read-only SELECTs, swaps the
 * relid of heap tables that have an ACTIVE, fresh Iceberg mirror for the mirror
 * table, so pg_lake's own planner hook can push the query down to DuckDB.
 *
 * Built and tested against PostgreSQL 16 with pg_lake (test/runtime_verify_*.sql).
 *
 * Not routed: writes, SELECT FOR UPDATE/SHARE, tables written by the current
 * transaction, mirrors that are not ACTIVE, lag above the threshold, and any
 * query that touches a table without a mirror (all-or-nothing per query).
 * Also not routed (1.15): pg_lake.enabled or
 * pg_lake_table.enable_heap_query_pushdown off; queries with a WHERE clause
 * when pg_lake_table.enable_heap_filter_pushdown is off; queries that
 * reference a char(n) column (DuckDB compares bpchar as plain VARCHAR) or a
 * column whose mirror type differs from the heap type, such as unbounded
 * numeric stored as double precision (query_uses_unroutable_column); and
 * statements that use a non-C collation for an ordering-dependent operation
 * anywhere in the tree, since DuckDB compares text bytewise
 * (collation_sensitive_walker).
 *
 * When the heap had columns dropped before create_sync, its column numbers
 * differ from the mirror's; the swap then renumbers the query's columns by
 * name (heap_to_mirror_attmap). Whole-row references, column aliases and
 * explicit JOINs on such a table stay on the heap.
 *
 * 1.17: the same planner hook makes UPDATE and DELETE on column-store tables
 * (CREATE TABLE ... USING duckdb, listed in lake_sync.column_store_tables)
 * require full query pushdown; see column_store_require_pushdown.
 */
#include "postgres.h"
#include "fmgr.h"
#include "miscadmin.h"
#include "access/xact.h"
#include "catalog/namespace.h"
#include "commands/explain.h"
#include "executor/executor.h"
#include "executor/spi.h"
#include "lib/stringinfo.h"
#include "nodes/nodeFuncs.h"
#include "nodes/parsenodes.h"
#include "access/genam.h"
#include "access/htup_details.h"
#include "access/attmap.h"
#include "access/sysattr.h"
#include "access/table.h"
#include "rewrite/rewriteManip.h"
#include "catalog/pg_am.h"
#include "catalog/pg_class.h"
#include "catalog/pg_index.h"
#include "catalog/pg_operator.h"
#include "catalog/pg_type.h"
#include "optimizer/tlist.h"
#include "parser/parse_coerce.h"
#include "utils/pg_locale.h"
#include "nodes/makefuncs.h"
#include "optimizer/optimizer.h"
#include "optimizer/planner.h"
#include "utils/rel.h"
#include "utils/syscache.h"
#include "parser/parse_relation.h"
#include "parser/parsetree.h"
#include "utils/acl.h"
#include "utils/builtins.h"
#include "utils/guc.h"
#include "utils/hsearch.h"
#include "utils/inval.h"
#include "utils/lsyscache.h"
#include "utils/memutils.h"
#include "utils/timestamp.h"

#include "pg_lake/util/rel_utils.h"
#include "pg_lake/fdw/shippable.h"

static bool AutoRoutingEnabled = false;
static bool RoutingDebug = false;
static int	MaxLagSeconds = 30;
static int	CacheTtlMs = 1000;

/* documented pg_lake switches (see DuckDB 加速功能.md, 前置参数配置) */
static bool HeapQueryPushdown = true;	/* pg_lake_table.enable_heap_query_pushdown */
static bool HeapFilterPushdown = true;	/* pg_lake_table.enable_heap_filter_pushdown */
extern bool LakeSyncPgLakeEnabled;	/* pg_lake.enabled, defined in pg_lake_sync.c */

/*
 * lake_sync.routing_debug: explain each routing decision at DEBUG1 (visible with
 * client_min_messages = debug1). Off by default, so the planner hook adds no
 * log traffic unless asked for.
 */
#define ROUTE_DEBUG(...) \
	do { \
		if (RoutingDebug) \
			elog(DEBUG1, __VA_ARGS__); \
	} while (0)

static const char *
debug_relname(Oid relid)
{
	char	   *name = get_rel_name(relid);

	return name ? name : "(unknown)";
}

static const char *
debug_opname(Oid opno)
{
	char	   *name = get_opname(opno);

	return name ? name : "?";
}

static planner_hook_type PrevPlannerHook = NULL;
static bool InRouter = false;

/* heap oid -> mirror oid (or Invalid when not routable), cached per backend */
typedef struct RouteCacheEntry
{
	Oid			heapOid;		/* hash key */
	Oid			mirrorOid;		/* InvalidOid = not routable */
	TimestampTz fetchedAt;
	const char *reason;			/* static string, for routing_debug */
} RouteCacheEntry;

static HTAB *RouteCache = NULL;

/* heap oids written by the current transaction (cleared at xact end) */
static HTAB *WrittenTables = NULL;

void		lake_sync_router_init(void);

static PlannedStmt *lake_sync_planner(Query *parse, const char *query_string,
									  int cursorOptions, ParamListInfo boundParams
#if PG_VERSION_NUM >= 190000
									  ,ExplainState *es
#endif
);
static void router_xact_callback(XactEvent event, void *arg);

/* ---- written-table tracking ------------------------------------------- */

static void
mark_written(Oid relid)
{
	bool		found;

	if (WrittenTables == NULL)
	{
		HASHCTL		ctl;

		memset(&ctl, 0, sizeof(ctl));
		ctl.keysize = sizeof(Oid);
		ctl.entrysize = sizeof(Oid);
		ctl.hcxt = TopMemoryContext;
		WrittenTables = hash_create("lake_sync written tables", 64, &ctl,
									HASH_ELEM | HASH_BLOBS | HASH_CONTEXT);
	}
	(void) hash_search(WrittenTables, &relid, HASH_ENTER, &found);
}

static bool
was_written(Oid relid)
{
	bool		found;

	if (WrittenTables == NULL)
		return false;
	(void) hash_search(WrittenTables, &relid, HASH_FIND, &found);
	return found;
}

static void
router_xact_callback(XactEvent event, void *arg)
{
	if (event == XACT_EVENT_COMMIT || event == XACT_EVENT_ABORT ||
		event == XACT_EVENT_PARALLEL_COMMIT || event == XACT_EVENT_PARALLEL_ABORT)
	{
		if (WrittenTables != NULL)
		{
			hash_destroy(WrittenTables);
			WrittenTables = NULL;
		}
	}
}

/* record every relation a DML statement writes, before it runs */
static void
note_writes(Query *parse)
{
	ListCell   *lc;

	if (parse->commandType == CMD_SELECT && parse->rowMarks == NIL)
		return;
	if (parse->resultRelation > 0)
	{
		RangeTblEntry *rte = rt_fetch(parse->resultRelation, parse->rtable);

		if (rte->rtekind == RTE_RELATION)
			mark_written(rte->relid);
	}
	foreach(lc, parse->rowMarks)
	{
		RowMarkClause *rm = (RowMarkClause *) lfirst(lc);
		RangeTblEntry *rte = rt_fetch(rm->rti, parse->rtable);

		if (rte->rtekind == RTE_RELATION)
			mark_written(rte->relid);
	}
}

/* ---- route lookup ------------------------------------------------------ */

/*
 * Look up (with a per-backend TTL cache) whether heapOid can be served from a
 * mirror. Returns the mirror oid or InvalidOid; *reason says why not.
 */
static Oid
lookup_route(Oid heapOid, const char **reason)
{
	RouteCacheEntry *e;
	bool		found;
	TimestampTz now = GetCurrentTimestamp();
	StringInfoData q;
	int			rc;

	if (RouteCache == NULL)
	{
		HASHCTL		ctl;

		memset(&ctl, 0, sizeof(ctl));
		ctl.keysize = sizeof(Oid);
		ctl.entrysize = sizeof(RouteCacheEntry);
		ctl.hcxt = TopMemoryContext;
		RouteCache = hash_create("lake_sync route cache", 128, &ctl,
								 HASH_ELEM | HASH_BLOBS | HASH_CONTEXT);
	}

	e = hash_search(RouteCache, &heapOid, HASH_ENTER, &found);
	if (found && !TimestampDifferenceExceeds(e->fetchedAt, now, CacheTtlMs))
	{
		*reason = e->reason;
		return e->mirrorOid;
	}

	e->heapOid = heapOid;
	e->mirrorOid = InvalidOid;
	e->fetchedAt = now;
	e->reason = "no mirror";

	/* SPI inside the planner: guarded by InRouter, read-only */
	if (SPI_connect() != SPI_OK_CONNECT)
	{
		e->reason = "SPI_connect failed";
		*reason = e->reason;
		return InvalidOid;
	}
	initStringInfo(&q);
	appendStringInfo(&q,
					 "SELECT mirror_table_oid::int8, sync_state, "
					 "COALESCE(EXTRACT(EPOCH FROM (now() - last_sync_time))::int8, 2147483647) "
					 "FROM lake_sync.sync_tables WHERE heap_table_oid = %u", heapOid);
	rc = SPI_execute(q.data, true, 1);
	if (rc == SPI_OK_SELECT && SPI_processed == 1)
	{
		bool		isnull;
		Oid			mirror;
		char	   *state;
		int64		lag;

		mirror = (Oid) DatumGetInt64(SPI_getbinval(SPI_tuptable->vals[0],
												   SPI_tuptable->tupdesc, 1, &isnull));
		state = SPI_getvalue(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 2);
		lag = DatumGetInt64(SPI_getbinval(SPI_tuptable->vals[0],
										  SPI_tuptable->tupdesc, 3, &isnull));
		if (strcmp(state, "ACTIVE") != 0)
			e->reason = "mirror not ACTIVE";
		else if (!OidIsValid(mirror) || !IsPgLakeIcebergForeignTableById(mirror))
			e->reason = "mirror is missing or not an Iceberg table";
		else if (lag > MaxLagSeconds)
			e->reason = "mirror lag above lake_sync.max_lag_seconds";
		else
		{
			e->mirrorOid = mirror;
			e->reason = "routed";
		}
	}
	SPI_finish();

	*reason = e->reason;
	return e->mirrorOid;
}


/* ---- query-shape routing (spec 4c) ------------------------------------- */

/* is attno the first key column of some plain (non-partial, non-expression) btree index? */
static bool
attno_leads_index(Oid relid, AttrNumber attno)
{
	Relation	rel = table_open(relid, AccessShareLock);
	List	   *idxs = RelationGetIndexList(rel);
	ListCell   *lc;
	bool		found = false;

	foreach(lc, idxs)
	{
		Oid			ioid = lfirst_oid(lc);
		HeapTuple	tup = SearchSysCache1(INDEXRELID, ObjectIdGetDatum(ioid));

		if (HeapTupleIsValid(tup))
		{
			Form_pg_index ix = (Form_pg_index) GETSTRUCT(tup);

			if (ix->indisvalid && ix->indnkeyatts > 0 &&
				ix->indkey.values[0] == attno &&
				heap_attisnull(tup, Anum_pg_index_indpred, NULL) &&
				heap_attisnull(tup, Anum_pg_index_indexprs, NULL))
				found = true;
			ReleaseSysCache(tup);
		}
		if (found)
			break;
	}
	list_free(idxs);
	table_close(rel, AccessShareLock);
	return found;
}

/* does a top-level AND qual contain  indexed_col = const/param ? */
static bool
quals_have_indexed_equality(Node *quals, Index rti, Oid relid, const char **why)
{
	List	   *items;
	ListCell   *lc;

	if (quals == NULL)
		return false;
	items = IsA(quals, List) ? (List *) quals : list_make1(quals);
	if (IsA(quals, BoolExpr) && ((BoolExpr *) quals)->boolop == AND_EXPR)
		items = ((BoolExpr *) quals)->args;

	foreach(lc, items)
	{
		Node	   *q = (Node *) lfirst(lc);
		OpExpr	   *op;
		Node	   *l;
		Node	   *r;

		if (!IsA(q, OpExpr))
			continue;
		op = (OpExpr *) q;
		if (list_length(op->args) != 2)
			continue;
		l = (Node *) linitial(op->args);
		r = (Node *) lsecond(op->args);
		while (l && IsA(l, RelabelType))
			l = (Node *) ((RelabelType *) l)->arg;
		while (r && IsA(r, RelabelType))
			r = (Node *) ((RelabelType *) r)->arg;

		if (IsA(r, Var) && !IsA(l, Var))
		{
			Node	   *t = l;

			l = r;
			r = t;
		}
		if (!IsA(l, Var) || !(IsA(r, Const) || IsA(r, Param)))
			continue;
		if (((Var *) l)->varno != rti || ((Var *) l)->varlevelsup != 0)
			continue;
		{
			HeapTuple	tup = SearchSysCache1(OPEROID, ObjectIdGetDatum(op->opno));
			bool		is_eq = false;

			if (HeapTupleIsValid(tup))
			{
				is_eq = (strcmp(NameStr(((Form_pg_operator) GETSTRUCT(tup))->oprname), "=") == 0);
				ReleaseSysCache(tup);
			}
			if (!is_eq)
			{
					ROUTE_DEBUG("pg_lake_sync: skipping index for non-equality operator \"%s\"", debug_opname(op->opno));
				continue;
			}
		}
		if (attno_leads_index(relid, ((Var *) l)->varattno))
			return true;
	}
	*why = "sequential scan preferred";
	return false;
}

/*
 * Spec 4c: point lookups (equality on a leading index column) stay on the heap;
 * everything else -- range, no WHERE, aggregates, multi-table joins -- is
 * eligible for the mirror. Returns true if the query should stay on the heap.
 */
static bool
query_prefers_heap(Query *parse, Index rti, const char **why)
{
	int			nrels = 0;
	ListCell   *lc;
	RangeTblEntry *rte;

	foreach(lc, parse->rtable)
	{
		RangeTblEntry *r = (RangeTblEntry *) lfirst(lc);

		if (r->rtekind == RTE_RELATION)
			nrels++;
		else
		{
			*why = "non-relation range table entry (subquery/CTE/function)";
			return false;
		}
	}
	if (nrels != 1)
	{
		*why = "multi-table query";
		return false;
	}
	if (parse->hasAggs || parse->groupClause != NIL || parse->hasWindowFuncs ||
		parse->distinctClause != NIL || parse->setOperations != NULL)
	{
		*why = "aggregate/group/window/distinct query";

		/*
		 * Aggregates always go to the mirror. The WHERE clause is still
		 * examined so routing_debug reports why no index applies (e.g.
		 * "skipping index for non-equality operator"); it never changes the
		 * decision.
		 */
		if (parse->jointree != NULL && parse->jointree->quals != NULL)
		{
			const char *qualWhy = *why;

			rte = rt_fetch(rti, parse->rtable);
			if (!quals_have_indexed_equality(parse->jointree->quals, rti, rte->relid, &qualWhy))
				*why = qualWhy;
		}
		return false;
	}
	if (parse->jointree == NULL || parse->jointree->quals == NULL)
	{
		*why = "no WHERE clause";
		return false;
	}
	rte = rt_fetch(rti, parse->rtable);
	return quals_have_indexed_equality(parse->jointree->quals, rti, rte->relid, why);
}

/* ---- the hook ---------------------------------------------------------- */

static bool
query_is_routable_shape(Query *parse)
{
	if (parse->commandType != CMD_SELECT)
		return false;
	if (parse->rowMarks != NIL)
		return false;			/* FOR UPDATE / SHARE */
	if (parse->hasModifyingCTE)
		return false;
	return true;
}

/*
 * Column numbers of a heap table and its mirror differ when the heap had
 * columns dropped before create_sync (the mirror is created without them).
 * The router swaps the relid, so every Var of the routed relation must be
 * renumbered to the mirror's attnum, matched by name; otherwise the planner
 * indexes past the mirror's attributes (backend crash, seen with
 * test/runtime_verify_b_items.sql B4).
 *
 * Returns NULL when the numbers already agree (the usual case). Otherwise
 * returns the map (heap attnum - 1 -> mirror attnum) and the mirror's column
 * names for the RTE's eref. *ok = false when a live heap column has no mirror
 * column of the same name.
 */
static AttrMap *
heap_to_mirror_attmap(Oid heapOid, Oid mirrorOid, List **colnames, bool *ok)
{
	Relation	heap = table_open(heapOid, AccessShareLock);
	Relation	mirror = table_open(mirrorOid, AccessShareLock);
	TupleDesc	hd = RelationGetDescr(heap);
	TupleDesc	md = RelationGetDescr(mirror);
	AttrMap    *map = make_attrmap(hd->natts);
	bool		identity = true;

	*ok = true;
	*colnames = NIL;
	for (int i = 0; i < hd->natts && *ok; i++)
	{
		Form_pg_attribute ha = TupleDescAttr(hd, i);
		int			found = 0;

		if (ha->attisdropped)
			continue;
		for (int j = 0; j < md->natts; j++)
		{
			Form_pg_attribute ma = TupleDescAttr(md, j);

			if (!ma->attisdropped &&
				strcmp(NameStr(ma->attname), NameStr(ha->attname)) == 0)
			{
				found = j + 1;
				break;
			}
		}
		if (found == 0)
			*ok = false;
		map->attnums[i] = found;
		if (found != i + 1)
			identity = false;
	}
	if (*ok && !identity)
	{
		for (int j = 0; j < md->natts; j++)
		{
			Form_pg_attribute ma = TupleDescAttr(md, j);

			*colnames = lappend(*colnames,
								makeString(pstrdup(ma->attisdropped ? "" : NameStr(ma->attname))));
		}
	}
	/* keep the locks: the planner expects the mirror to be locked like the heap */
	table_close(mirror, NoLock);
	table_close(heap, NoLock);
	if (!*ok || identity)
	{
		free_attrmap(map);
		return NULL;
	}
	return map;
}

/* renumber the user columns of an RTEPermissionInfo column set */
static Bitmapset *
remap_column_set(Bitmapset *cols, const AttrMap *map)
{
	Bitmapset  *result = NULL;
	int			x = -1;

	while ((x = bms_next_member(cols, x)) >= 0)
	{
		int			attno = x + FirstLowInvalidHeapAttributeNumber;

		if (attno > 0 && attno <= map->maplen && map->attnums[attno - 1] > 0)
			attno = map->attnums[attno - 1];
		result = bms_add_member(result, attno - FirstLowInvalidHeapAttributeNumber);
	}
	return result;
}

/* char(n), a domain over it, or an array of either */
static bool
is_bpchar_type(Oid typid)
{
	Oid			base = getBaseType(typid);
	Oid			elem;

	if (base == BPCHAROID)
		return true;
	elem = get_element_type(base);
	return OidIsValid(elem) && getBaseType(elem) == BPCHAROID;
}

/*
 * char(n) values are stored blank-padded in the mirror, but DuckDB treats
 * bpchar as plain VARCHAR, so pushed-down comparisons lose PostgreSQL's
 * trailing-space semantics (WHERE c = 'xy' matched 0 rows instead of 1).
 * The same applies to a column whose mirror type differs from the heap type
 * (pg_lake stores unbounded numeric as double precision, so routed reads
 * would return rounded values). Returns true, with the reason, when the
 * query references such a column of this relation (or the whole row). The
 * parser marks every referenced column in selectedCols, including
 * correlated references.
 */
static bool
query_uses_unroutable_column(Query *parse, RangeTblEntry *rte, Oid mirrorOid, const char **why)
{
	Relation	mirror;
	TupleDesc	md;
	RTEPermissionInfo *perminfo;
	Bitmapset  *cols;
	bool		wholeRow;
	Relation	heap;
	TupleDesc	hd;
	bool		found = false;

	if (rte->perminfoindex == 0)
		return false;
	perminfo = getRTEPermissionInfo(parse->rteperminfos, rte);
	cols = perminfo->selectedCols;
	wholeRow = bms_is_member(InvalidAttrNumber - FirstLowInvalidHeapAttributeNumber, cols);

	heap = table_open(rte->relid, AccessShareLock);
	mirror = table_open(mirrorOid, AccessShareLock);
	hd = RelationGetDescr(heap);
	md = RelationGetDescr(mirror);
	for (int i = 0; i < hd->natts && !found; i++)
	{
		Form_pg_attribute ha = TupleDescAttr(hd, i);

		if (ha->attisdropped)
			continue;
		if (!wholeRow &&
			!bms_is_member(ha->attnum - FirstLowInvalidHeapAttributeNumber, cols))
			continue;
		if (is_bpchar_type(ha->atttypid))
		{
			*why = psprintf("column \"%s\" is char(n), whose blank-padded comparison DuckDB does not keep",
							NameStr(ha->attname));
			found = true;
			break;
		}
		for (int j = 0; j < md->natts; j++)
		{
			Form_pg_attribute ma = TupleDescAttr(md, j);
			Oid			hb;
			Oid			mb;

			if (ma->attisdropped ||
				strcmp(NameStr(ma->attname), NameStr(ha->attname)) != 0)
				continue;
			hb = getBaseType(ha->atttypid);
			mb = getBaseType(ma->atttypid);
			/* varchar vs text and the like read the same; numeric vs double does not */
			if (hb != mb && !(IsBinaryCoercible(hb, mb) && IsBinaryCoercible(mb, hb)))
			{
				*why = psprintf("column \"%s\" is %s on the heap but %s on its mirror",
								NameStr(ha->attname),
								format_type_with_typemod(ha->atttypid, ha->atttypmod),
								format_type_with_typemod(ma->atttypid, ma->atttypmod));
				found = true;
			}
			break;
		}
	}
	table_close(mirror, NoLock);
	table_close(heap, NoLock);
	return found;
}

/* ---- collation: DuckDB orders and compares text bytewise (like COLLATE "C") ---- */

/*
 * True when using collid gives a different result than DuckDB's bytewise
 * comparison. Equality under a deterministic collation is byte equality, so
 * only ordering-dependent uses (ordering = true) are affected; a
 * nondeterministic collation differs for equality as well.
 */
static bool
collation_differs_from_duckdb(Oid collid, bool ordering)
{
	if (!OidIsValid(collid))
		return false;
	if (!get_collation_isdeterministic(collid))
		return true;
	if (!ordering)
		return false;
#if PG_VERSION_NUM >= 180000
	return !pg_newlocale_from_collation(collid)->collate_is_c;
#else
	return !lc_collate_is_c(collid);
#endif
}

/* operators whose result depends on the collation's ordering or case rules */
static bool
is_locale_dependent_operator(Oid opno)
{
	char	   *name = get_opname(opno);
	static const char *const ops[] = {"<", "<=", ">", ">=", "~~*", "!~~*", "~*", "!~*"};

	if (name == NULL)
		return false;
	for (int i = 0; i < lengthof(ops); i++)
		if (strcmp(name, ops[i]) == 0)
			return true;
	return false;
}

static bool
sort_list_collation_differs(List *sortList, List *tlist)
{
	ListCell   *lc;

	foreach(lc, sortList)
	{
		SortGroupClause *sgc = lfirst_node(SortGroupClause, lc);
		Node	   *expr = get_sortgroupclause_expr(sgc, tlist);

		if (collation_differs_from_duckdb(exprCollation(expr), true))
			return true;
	}
	return false;
}

static bool
is_min_max(Oid funcid)
{
	char	   *name = get_func_name(funcid);

	return name != NULL && (strcmp(name, "min") == 0 || strcmp(name, "max") == 0);
}

/* walks the whole statement, including subqueries, CTEs and sublinks */
static bool
collation_sensitive_walker(Node *node, void *context)
{
	const char **why = (const char **) context;

	if (node == NULL)
		return false;
	if (IsA(node, Query))
	{
		Query	   *q = (Query *) node;
		ListCell   *lc;

		if (sort_list_collation_differs(q->sortClause, q->targetList))
		{
			*why = "ORDER BY";
			return true;
		}
		foreach(lc, q->windowClause)
		{
			WindowClause *wc = lfirst_node(WindowClause, lc);

			if (sort_list_collation_differs(wc->orderClause, q->targetList))
			{
				*why = "a window ORDER BY";
				return true;
			}
		}
		return query_tree_walker(q, collation_sensitive_walker, context, 0);
	}
	if (IsA(node, OpExpr))
	{
		OpExpr	   *op = (OpExpr *) node;

		if (collation_differs_from_duckdb(op->inputcollid, is_locale_dependent_operator(op->opno)))
		{
			*why = "a text comparison";
			return true;
		}
	}
	else if (IsA(node, ScalarArrayOpExpr))
	{
		ScalarArrayOpExpr *op = (ScalarArrayOpExpr *) node;

		if (collation_differs_from_duckdb(op->inputcollid, is_locale_dependent_operator(op->opno)))
		{
			*why = "a text comparison";
			return true;
		}
	}
	else if (IsA(node, RowCompareExpr))
	{
		ListCell   *lc;

		foreach(lc, ((RowCompareExpr *) node)->inputcollids)
		{
			if (collation_differs_from_duckdb(lfirst_oid(lc), true))
			{
				*why = "a row comparison";
				return true;
			}
		}
	}
	else if (IsA(node, MinMaxExpr))
	{
		if (collation_differs_from_duckdb(((MinMaxExpr *) node)->inputcollid, true))
		{
			*why = "GREATEST/LEAST";
			return true;
		}
	}
	else if (IsA(node, Aggref))
	{
		Aggref	   *agg = (Aggref *) node;

		if (collation_differs_from_duckdb(agg->inputcollid,
										  agg->aggorder != NIL || is_min_max(agg->aggfnoid)))
		{
			*why = "an aggregate (min/max or ORDER BY in the aggregate)";
			return true;
		}
	}
	else if (IsA(node, WindowFunc))
	{
		WindowFunc *wf = (WindowFunc *) node;

		if (collation_differs_from_duckdb(wf->inputcollid, is_min_max(wf->winfnoid)))
		{
			*why = "a window min/max";
			return true;
		}
	}
	return expression_tree_walker(node, collation_sensitive_walker, context);
}

/* the statement being planned, checked lazily once per planner call */
static Query *RouteTopQuery = NULL;
static int	RouteTopCollation = -1;	/* -1 not checked yet, 0 no, 1 yes */
static const char *RouteTopCollationWhy = NULL;

static bool
top_query_collation_sensitive(const char **why)
{
	if (RouteTopQuery == NULL)
		return false;
	if (RouteTopCollation < 0)
	{
		const char *w = NULL;

		RouteTopCollation = collation_sensitive_walker((Node *) RouteTopQuery, (void *) &w) ? 1 : 0;
		RouteTopCollationWhy = w;
	}
	*why = RouteTopCollationWhy;
	return RouteTopCollation == 1;
}

static void route_query_tree(Query *parse);

/* route a single query level; subqueries/CTEs are handled by route_query_tree */
static void
route_one_query(Query *parse)
{
	ListCell   *lc;
	List	   *idxList = NIL;
	List	   *mirrorList = NIL;
	bool		routable = true;
	int			idx = 0;
	int			nrel = 0;
	const char *routeWhy = NULL;

	if (!query_is_routable_shape(parse))
		return;

	InRouter = true;
	PG_TRY();
	{
		foreach(lc, parse->rtable)
		{
			RangeTblEntry *rte = (RangeTblEntry *) lfirst(lc);
			const char *reason = NULL;
			Oid			mirror;

			idx++;
			if (rte->rtekind != RTE_RELATION)
				continue;
			if (rte->relkind != RELKIND_RELATION &&
				rte->relkind != RELKIND_PARTITIONED_TABLE)
			{
				/* views are already expanded; foreign tables etc. are left alone */
				continue;
			}
			/* catalogs and our own metadata are never routed */
			if (rte->relid < FirstNormalObjectId)
				continue;

			nrel++;
			if (was_written(rte->relid))
			{
				routable = false;
					ROUTE_DEBUG("pg_lake_sync: not routing %s: written by this transaction", debug_relname(rte->relid));
				break;
			}
			mirror = lookup_route(rte->relid, &reason);
			if (!OidIsValid(mirror))
			{
				routable = false;
				if (strcmp(reason, "no mirror") != 0)
					ROUTE_DEBUG("pg_lake_sync: not routing %s: %s", debug_relname(rte->relid), reason);
				break;
			}
			ROUTE_DEBUG("pg_lake_sync: found sync table %s (heap=%u, iceberg=%u)", debug_relname(rte->relid), rte->relid, mirror);
			if (pg_class_aclcheck(mirror, GetUserId(), ACL_SELECT) != ACLCHECK_OK)
			{
				routable = false;
				ROUTE_DEBUG("pg_lake_sync: not routing %s: no SELECT privilege on its mirror", debug_relname(rte->relid));
				break;
			}
			idxList = lappend_int(idxList, idx);
			mirrorList = lappend_oid(mirrorList, mirror);
		}
	}
	PG_FINALLY();
	{
		InRouter = false;
	}
	PG_END_TRY();

	if (!routable || nrel == 0 || idxList == NIL)
		return;

	/* pg_lake_table.enable_heap_filter_pushdown = off: filtered queries stay on the heap */
	if (!HeapFilterPushdown && parse->jointree != NULL && parse->jointree->quals != NULL)
	{
		ROUTE_DEBUG("pg_lake_sync: not routing %s: pg_lake_table.enable_heap_filter_pushdown is off",
					debug_relname(rt_fetch(linitial_int(idxList), parse->rtable)->relid));
		return;
	}


	/* DuckDB compares text bytewise: collation-dependent statements stay on the heap */
	{
		const char *collWhy = NULL;

		if (top_query_collation_sensitive(&collWhy))
		{
			ROUTE_DEBUG("pg_lake_sync: not routing %s: %s uses a collation other than C, and DuckDB compares text bytewise",
						debug_relname(rt_fetch(linitial_int(idxList), parse->rtable)->relid), collWhy);
			return;
		}
	}

	/* spec 4c: an indexed point lookup on a single table stays on the heap */
	{
		const char *why = NULL;
		int			first = linitial_int(idxList);

		if (list_length(idxList) == 1 && query_prefers_heap(parse, first, &why))
		{
				ROUTE_DEBUG("pg_lake_sync: keeping %s on the heap table (index equality lookup)", debug_relname(rt_fetch(first, parse->rtable)->relid));
			return;
		}
		routeWhy = why;
	}

	/* all-or-nothing: rewrite every base relation to its mirror */
	{
		ListCell   *li,
				   *lm,
				   *lp;
		List	   *maps = NIL;
		List	   *names = NIL;
		bool		needRemap = false;
		int			k = 0;

		/* match heap and mirror column numbers before anything is changed */
		forboth(li, idxList, lm, mirrorList)
		{
			RangeTblEntry *rte = rt_fetch(lfirst_int(li), parse->rtable);
			List	   *colnames = NIL;
			bool		ok;
			AttrMap    *map;
			const char *colwhy = NULL;

			if (query_uses_unroutable_column(parse, rte, lfirst_oid(lm), &colwhy))
			{
				ROUTE_DEBUG("pg_lake_sync: not routing %s: %s", debug_relname(rte->relid), colwhy);
				return;
			}
			map = heap_to_mirror_attmap(rte->relid, lfirst_oid(lm), &colnames, &ok);

			if (!ok)
			{
				ROUTE_DEBUG("pg_lake_sync: not routing %s: a column is missing on its mirror",
							debug_relname(rte->relid));
				return;
			}
			if (map != NULL && rte->alias != NULL && rte->alias->colnames != NIL)
			{
				ROUTE_DEBUG("pg_lake_sync: not routing %s: column aliases on a table whose mirror numbers its columns differently",
							debug_relname(rte->relid));
				return;
			}
			if (map != NULL)
				needRemap = true;
			maps = lappend(maps, map);
			names = lappend(names, colnames);
		}

		if (needRemap)
		{
			Query	   *mapped = parse;

			/* join RTEs carry input column numbers (joinleftcols etc.): keep it simple */
			foreach(lc, parse->rtable)
			{
				if (((RangeTblEntry *) lfirst(lc))->rtekind == RTE_JOIN)
				{
					ROUTE_DEBUG("pg_lake_sync: not routing: explicit JOIN on a table whose mirror numbers its columns differently");
					return;
				}
			}
			/* map_variable_attnos copies, so parse is untouched until all maps succeed */
			forboth(li, idxList, lp, maps)
			{
				bool		wholeRow = false;

				if (lfirst(lp) == NULL)
					continue;
				mapped = (Query *) map_variable_attnos((Node *) mapped, lfirst_int(li), 0,
													   (AttrMap *) lfirst(lp), InvalidOid, &wholeRow);
				if (wholeRow)
				{
					ROUTE_DEBUG("pg_lake_sync: not routing: whole-row reference to a table whose mirror numbers its columns differently");
					return;
				}
			}
			*parse = *mapped;
		}

		forthree(li, idxList, lm, mirrorList, lp, maps)
		{
			RangeTblEntry *rte = rt_fetch(lfirst_int(li), parse->rtable);
			AttrMap    *map = (AttrMap *) lfirst(lp);
			List	   *colnames = (List *) list_nth(names, k++);

				ROUTE_DEBUG("pg_lake_sync: routing %s to iceberg table %s (%s)", debug_relname(rte->relid), debug_relname(lfirst_oid(lm)), routeWhy ? routeWhy : "mirror preferred");
			/*
			 * Check permissions against the heap table the user named, BEFORE the
			 * swap, so a user without SELECT on the heap is never routed. Then swap
			 * the relid in both the RTE and its RTEPermissionInfo: PG16+ requires
			 * them to match and requires a valid perminfoindex for a plain relation.
			 * The executor will check the mirror table as well. pg_lake's planner
			 * hook then sees a lake foreign table and pushes the query down.
			 */
			if (rte->perminfoindex > 0)
			{
				RTEPermissionInfo *perminfo = getRTEPermissionInfo(parse->rteperminfos, rte);
				List	   *oneRte = list_make1(rte);
				List	   *onePerm = list_make1(perminfo);

				(void) ExecCheckPermissions(oneRte, onePerm, true);
				perminfo->relid = lfirst_oid(lm);
				if (map != NULL)
					perminfo->selectedCols = remap_column_set(perminfo->selectedCols, map);
			}
			rte->relid = lfirst_oid(lm);
			rte->relkind = get_rel_relkind(rte->relid);
			rte->inh = false;		/* the mirror is a plain foreign table */
			if (map != NULL)
				rte->eref = makeAlias(rte->eref->aliasname, colnames);
		}
		ROUTE_DEBUG("pg_lake_sync: query rewritten to use underlying table");
	}

}

/* spec 4e: route CTEs and FROM-subqueries independently of the outer query */
static void
route_query_tree(Query *parse)
{
	ListCell   *lc;

	foreach(lc, parse->cteList)
	{
		CommonTableExpr *cte = (CommonTableExpr *) lfirst(lc);

		if (IsA(cte->ctequery, Query) && !cte->cterecursive)
			route_query_tree((Query *) cte->ctequery);
	}
	foreach(lc, parse->rtable)
	{
		RangeTblEntry *rte = (RangeTblEntry *) lfirst(lc);

		if (rte->rtekind == RTE_SUBQUERY && rte->subquery != NULL)
			route_query_tree(rte->subquery);
	}
	route_one_query(parse);
}

/* ---- column-store UPDATE/DELETE: full query pushdown (1.17) ------------ */

/*
 * DuckDB 加速功能.md (列存表, UPDATE / DELETE 的限制; Q3): UPDATE and DELETE on a
 * column-store table must be pushdownable to DuckDB as a whole. pg_lake itself
 * would run such a statement as a Foreign Scan plus local plan nodes, so the
 * planner hook raises "require full query pushdown" instead when the statement
 *   - reads a table that is not a pg_lake table (e.g. a correlated subquery on
 *     a heap table) or a table on another query engine,
 *   - calls a function or operator pg_lake cannot push down (PL/pgSQL ...), or
 *   - has a data-modifying WITH, or is one (WITH x AS (UPDATE ...) ...).
 * pg_lake's own list of objects it cannot push down (CollectNotShippableObjects,
 * the "Not Vectorized Constructs" of EXPLAIN VERBOSE) decides the first two;
 * its SQL syntax entries are ignored, since a plain DELETE already reports an
 * empty target list. Parameters ($1, PL/pgSQL variables) and now() push down.
 *
 * Only tables listed in lake_sync.column_store_tables are checked: plain
 * USING iceberg tables, sync mirrors (written by apply) and column-store tables
 * created before 1.17 keep pg_lake's behaviour.
 */
#define COLUMN_STORE_PUSHDOWN_HINT \
	"Run the part that cannot be pushed down in a separate statement, make every table " \
	"the statement reads a pg_lake table, or write to a heap table instead."

typedef struct ColumnStoreCacheEntry
{
	Oid			relid;			/* hash key */
	bool		isColumnStore;
} ColumnStoreCacheEntry;

/* relid -> listed in lake_sync.column_store_tables; reset by relcache invalidation */
static HTAB *ColumnStoreCache = NULL;

extern Oid	lake_sync_column_store_registry(void);

static void
column_store_cache_invalidate(Datum arg, Oid relid)
{
	if (ColumnStoreCache == NULL)
		return;
	if (OidIsValid(relid))
		(void) hash_search(ColumnStoreCache, &relid, HASH_REMOVE, NULL);
	else
	{
		hash_destroy(ColumnStoreCache);
		ColumnStoreCache = NULL;
	}
}

/* is relid a column-store table (CREATE TABLE ... USING duckdb, 1.17 or later)? */
static bool
is_column_store_table(Oid relid)
{
	ColumnStoreCacheEntry *e;
	volatile bool result = false;
	bool		savedInRouter = InRouter;

	if (get_rel_relkind(relid) != RELKIND_FOREIGN_TABLE ||
		!IsAnyLakeForeignTableById(relid))
		return false;
	if (ColumnStoreCache != NULL &&
		(e = hash_search(ColumnStoreCache, &relid, HASH_FIND, NULL)) != NULL)
		return e->isColumnStore;

	if (OidIsValid(lake_sync_column_store_registry()))
	{
		/* SPI inside the planner: guarded by InRouter, read-only */
		InRouter = true;
		PG_TRY();
		{
			Oid			types[1] = {OIDOID};
			Datum		values[1];

			values[0] = ObjectIdGetDatum(relid);
			if (SPI_connect() != SPI_OK_CONNECT)
				elog(ERROR, "lake_sync: SPI_connect failed");
			if (SPI_execute_with_args("SELECT 1 FROM lake_sync.column_store_tables WHERE relid = $1",
									  1, types, values, NULL, true, 1) == SPI_OK_SELECT &&
				SPI_processed > 0)
				result = true;
			SPI_finish();
		}
		PG_FINALLY();
		{
			InRouter = savedInRouter;
		}
		PG_END_TRY();
	}

	if (ColumnStoreCache == NULL)
	{
		HASHCTL		ctl;

		memset(&ctl, 0, sizeof(ctl));
		ctl.keysize = sizeof(Oid);
		ctl.entrysize = sizeof(ColumnStoreCacheEntry);
		ctl.hcxt = TopMemoryContext;
		ColumnStoreCache = hash_create("lake_sync column-store tables", 64, &ctl,
									   HASH_ELEM | HASH_BLOBS | HASH_CONTEXT);
	}
	e = hash_search(ColumnStoreCache, &relid, HASH_ENTER, NULL);
	e->isColumnStore = result;
	return result;
}

/* for ddl_hook.c: columns added to a column-store table are adjusted too (1.18) */
bool		lake_sync_is_column_store_table(Oid relid);

bool
lake_sync_is_column_store_table(Oid relid)
{
	return is_column_store_table(relid);
}

static void
column_store_require_pushdown(Query *parse)
{
	ListCell   *lc;
	RangeTblEntry *rte;
	StringInfoData why;
	HTAB	   *objs;

	/* WITH x AS (UPDATE / DELETE on a column-store table) ...: nested DML */
	foreach(lc, parse->cteList)
	{
		CommonTableExpr *cte = (CommonTableExpr *) lfirst(lc);
		Query	   *cq = (Query *) cte->ctequery;

		if (cq != NULL && IsA(cq, Query) &&
			(cq->commandType == CMD_UPDATE || cq->commandType == CMD_DELETE) &&
			cq->resultRelation > 0)
		{
			RangeTblEntry *crte = rt_fetch(cq->resultRelation, cq->rtable);

			if (crte->rtekind == RTE_RELATION && is_column_store_table(crte->relid))
				ereport(ERROR,
						(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
						 errmsg("UPDATE and DELETE on column-store table \"%s\" require full query pushdown",
								get_rel_name(crte->relid)),
						 errdetail("The %s is a data-modifying statement in WITH.",
								   cq->commandType == CMD_UPDATE ? "UPDATE" : "DELETE"),
						 errhint(COLUMN_STORE_PUSHDOWN_HINT)));
		}
	}

	if ((parse->commandType != CMD_UPDATE && parse->commandType != CMD_DELETE) ||
		parse->resultRelation <= 0)
		return;
	rte = rt_fetch(parse->resultRelation, parse->rtable);
	if (rte->rtekind != RTE_RELATION || !is_column_store_table(rte->relid))
		return;

	initStringInfo(&why);
	if (parse->hasModifyingCTE)
		appendStringInfoString(&why, "a data-modifying statement in WITH");
	objs = CollectNotShippableObjects((Node *) parse);
	if (objs != NULL)
	{
		HASH_SEQ_STATUS status;
		NotShippableObject *o;

		hash_seq_init(&status, objs);
		while ((o = hash_seq_search(&status)) != NULL)
		{
			const char *desc;

			switch (o->reason)
			{
				case NOT_SHIPPABLE_TABLE:
				case NOT_SHIPPABLE_MIXED_QUERY_ENGINES:
				case NOT_SHIPPABLE_MIXED_QUERY_ENGINE_USERS:
				case NOT_SHIPPABLE_FUNCTION:
				case NOT_SHIPPABLE_OPERATOR:
					break;
				default:
					continue;
			}
			desc = GetNotShippableDescription(o->reason, o->classId, o->objectId);
			if (desc == NULL)
				continue;
			if (why.len > 0)
				appendStringInfoString(&why, ", ");
			appendStringInfoString(&why, desc);
		}
		hash_destroy(objs);
	}
	if (why.len > 0)
		ereport(ERROR,
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg("UPDATE and DELETE on column-store table \"%s\" require full query pushdown",
						get_rel_name(rte->relid)),
				 errdetail("The %s cannot be pushed down to DuckDB as a whole: %s.",
						   parse->commandType == CMD_UPDATE ? "UPDATE" : "DELETE", why.data),
				 errhint(COLUMN_STORE_PUSHDOWN_HINT)));
	pfree(why.data);
}

static PlannedStmt *
lake_sync_planner(Query *parse, const char *query_string,
				  int cursorOptions, ParamListInfo boundParams
#if PG_VERSION_NUM >= 190000
				  ,ExplainState *es
#endif
)
{
	/* UPDATE / DELETE on a column-store table must push down as a whole (1.17) */
	if (!InRouter && !IsBinaryUpgrade && IsNormalProcessingMode() &&
		(parse->commandType == CMD_UPDATE || parse->commandType == CMD_DELETE ||
		 parse->cteList != NIL))
		column_store_require_pushdown(parse);

	if (AutoRoutingEnabled && !InRouter && !IsBinaryUpgrade && IsNormalProcessingMode())
	{
		/* remember writes so later SELECTs in this transaction read their own data */
		note_writes(parse);
		if (LakeSyncPgLakeEnabled && HeapQueryPushdown)
		{
			Query	   *savedTop = RouteTopQuery;
			int			savedState = RouteTopCollation;
			const char *savedWhy = RouteTopCollationWhy;

			RouteTopQuery = parse;
			RouteTopCollation = -1;
			route_query_tree(parse);
			RouteTopQuery = savedTop;
			RouteTopCollation = savedState;
			RouteTopCollationWhy = savedWhy;
		}
		else
			ROUTE_DEBUG("pg_lake_sync: not routing: %s is off",
						LakeSyncPgLakeEnabled ? "pg_lake_table.enable_heap_query_pushdown" : "pg_lake.enabled");
	}

#if PG_VERSION_NUM >= 190000
	if (PrevPlannerHook)
		return PrevPlannerHook(parse, query_string, cursorOptions, boundParams, es);
	return standard_planner(parse, query_string, cursorOptions, boundParams, es);
#else
	if (PrevPlannerHook)
		return PrevPlannerHook(parse, query_string, cursorOptions, boundParams);
	return standard_planner(parse, query_string, cursorOptions, boundParams);
#endif
}

/* ---- init -------------------------------------------------------------- */

void
lake_sync_router_init(void)
{
	DefineCustomBoolVariable("lake_sync.auto_routing_enabled",
							 "Route read-only SELECTs on synced tables to their Iceberg mirror.",
							 NULL, &AutoRoutingEnabled, false,
							 PGC_USERSET, 0, NULL, NULL, NULL);
	DefineCustomBoolVariable("lake_sync.routing_debug",
							 "Log each routing decision at DEBUG1 (set client_min_messages = debug1 to see it).",
							 NULL, &RoutingDebug, false,
							 PGC_USERSET, 0, NULL, NULL, NULL);
	DefineCustomIntVariable("lake_sync.max_lag_seconds",
							"Maximum mirror lag for which queries are routed.",
							NULL, &MaxLagSeconds, 30, 0, INT_MAX,
							PGC_USERSET, GUC_UNIT_S, NULL, NULL, NULL);
	DefineCustomIntVariable("lake_sync.route_cache_ttl_ms",
							"How long routing decisions are cached per backend.",
							NULL, &CacheTtlMs, 1000, 0, 600000,
							PGC_USERSET, 0, NULL, NULL, NULL);
	DefineCustomBoolVariable("pg_lake_table.enable_heap_query_pushdown",
							 "Allow SELECTs on synced heap tables to be routed to their DuckDB mirror.",
							 "Routing also needs lake_sync.auto_routing_enabled.",
							 &HeapQueryPushdown, true,
							 PGC_USERSET, 0, NULL, NULL, NULL);
	DefineCustomBoolVariable("pg_lake_table.enable_heap_filter_pushdown",
							 "Allow routed SELECTs with a WHERE filter to run on the DuckDB mirror.",
							 "When off, only unfiltered scans and aggregates are routed.",
							 &HeapFilterPushdown, true,
							 PGC_USERSET, 0, NULL, NULL, NULL);

	PrevPlannerHook = planner_hook;
	planner_hook = lake_sync_planner;
	RegisterXactCallback(router_xact_callback, NULL);
	CacheRegisterRelcacheCallback(column_store_cache_invalidate, (Datum) 0);
}
