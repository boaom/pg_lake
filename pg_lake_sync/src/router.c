/*
 * router.c
 *
 * M3: automatic routing. A planner_hook that, for read-only SELECTs, swaps the
 * relid of heap tables that have an ACTIVE, fresh Iceberg mirror for the mirror
 * table, so pg_lake's own planner hook can push the query down to DuckDB.
 *
 * NOTE: like M1/M2 this has not been compiled (no PG dev headers in the
 * authoring sandbox). Written against PG 17 headers.
 *
 * Not routed: writes, SELECT FOR UPDATE/SHARE, tables written by the current
 * transaction, mirrors that are not ACTIVE, lag above the threshold, and any
 * query that touches a table without a mirror (all-or-nothing per query).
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
#include "access/table.h"
#include "catalog/pg_am.h"
#include "catalog/pg_index.h"
#include "catalog/pg_operator.h"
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
#include "utils/lsyscache.h"
#include "utils/memutils.h"
#include "utils/timestamp.h"

#include "pg_lake/util/rel_utils.h"

static bool AutoRoutingEnabled = false;
static bool RoutingDebug = false;
static int	MaxLagSeconds = 30;
static int	CacheTtlMs = 1000;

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
					elog(DEBUG1, "pg_lake_sync: skipping index for non-equality operator");
				continue;
			}
		}
		if (attno_leads_index(relid, ((Var *) l)->varattno))
			return true;
	}
	*why = "no indexed equality predicate";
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
					elog(DEBUG1, "pg_lake_sync: not routed: table %u written by this transaction",
						 rte->relid);
				break;
			}
			mirror = lookup_route(rte->relid, &reason);
			if (!OidIsValid(mirror))
			{
				routable = false;
				if (strcmp(reason, "no mirror") != 0)
					elog(DEBUG1, "pg_lake_sync: not routed: table %u: %s", rte->relid, reason);
				break;
			}
			if (pg_class_aclcheck(mirror, GetUserId(), ACL_SELECT) != ACLCHECK_OK)
			{
				routable = false;
				elog(DEBUG1, "pg_lake_sync: not routed: no SELECT on mirror of table %u", rte->relid);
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


	/* spec 4c: an indexed point lookup on a single table stays on the heap */
	{
		const char *why = NULL;
		int			first = linitial_int(idxList);

		if (list_length(idxList) == 1 && query_prefers_heap(parse, first, &why))
		{
				elog(DEBUG1, "pg_lake_sync: found sync table %u, routing to heap (index equality lookup)",
					 rt_fetch(first, parse->rtable)->relid);
			return;
		}
		if (why != NULL)
			elog(DEBUG1, "pg_lake_sync: mirror preferred: %s", why);
	}

	/* all-or-nothing: rewrite every base relation to its mirror */
	{
		ListCell   *li,
				   *lm;

		forboth(li, idxList, lm, mirrorList)
		{
			RangeTblEntry *rte = rt_fetch(lfirst_int(li), parse->rtable);

				elog(DEBUG1, "pg_lake_sync: routing %u to mirror table %u (query rewritten to use mirror table)", rte->relid, lfirst_oid(lm));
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
			}
			rte->relid = lfirst_oid(lm);
			rte->relkind = get_rel_relkind(rte->relid);
			rte->inh = false;		/* the mirror is a plain foreign table */
		}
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

static PlannedStmt *
lake_sync_planner(Query *parse, const char *query_string,
				  int cursorOptions, ParamListInfo boundParams
#if PG_VERSION_NUM >= 190000
				  ,ExplainState *es
#endif
)
{
	if (AutoRoutingEnabled && !InRouter && !IsBinaryUpgrade && IsNormalProcessingMode())
	{
		/* remember writes so later SELECTs in this transaction read their own data */
		note_writes(parse);
		route_query_tree(parse);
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
							 "Emit a NOTICE explaining each routing decision.",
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

	PrevPlannerHook = planner_hook;
	planner_hook = lake_sync_planner;
	RegisterXactCallback(router_xact_callback, NULL);
}
