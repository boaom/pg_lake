/*
 * task.c
 *
 * Runs one lake_sync maintenance task (create / reset / force) in a short-lived
 * dynamic background worker, so that SQL can call them with a plain SELECT.
 *
 * Why a worker: the underlying procedures COMMIT several times (a logical slot
 * cannot be created in a transaction that has already written, and the slot may
 * only advance after the apply transaction committed). A function called from a
 * user's SELECT cannot commit.
 *
 * How: the worker connects back to its own database over the local unix socket
 * with libpq and runs "CALL ..." there, exactly like a psql client would. This
 * gives the procedure a normal top-level, non-atomic execution context (portal,
 * snapshots, resource owners). Emulating that inside the worker with SPI or a
 * hand-built portal failed (missing outer snapshot) or crashed (SIGSEGV after
 * the procedure's COMMIT). The worker only records the outcome in
 * lake_sync.task_results; the caller waits for it and re-raises its error.
 * On success the message column carries the NOTICE / INFO / WARNING messages
 * the procedure raised in the worker's session; the caller re-raises them, so
 * e.g. reset_sync's "Sync reset completed ..." reaches the client.
 *
 * The task runs as the calling role (GetUserId()). A role that cannot log in
 * (a NOLOGIN role the caller switched to with SET ROLE, e.g. the owner of the
 * extension) cannot open the worker's connections, so the worker then logs in
 * as the session user (or the authenticated user) and switches to the calling
 * role with SET ROLE before the CALL.
 *
 * Requirement: local socket connections for the role the worker logs in as
 * must not need a password (trust / peer), see pg_hba.conf.
 *
 * The worker only sees committed data, so a table created in the caller's own
 * still-open transaction is not visible to it.
 */
#include "postgres.h"

#include "access/htup_details.h"
#include "access/xact.h"
#include "catalog/pg_authid.h"
#include "catalog/pg_type.h"
#include "commands/dbcommands.h"
#include "executor/spi.h"
#include "fmgr.h"
#include "lib/stringinfo.h"
#include "miscadmin.h"
#include "pgstat.h"
#include "postmaster/bgworker.h"
#include "postmaster/postmaster.h"
#include "storage/ipc.h"
#include "tcop/tcopprot.h"
#include "utils/acl.h"
#include "utils/builtins.h"
#include "utils/memutils.h"
#include "utils/snapmgr.h"
#include "utils/syscache.h"

#include "libpq-fe.h"

PG_FUNCTION_INFO_V1(pg_lake_sync_run_task);

PGDLLEXPORT void lake_sync_task_main(Datum main_arg);
extern bool lake_sync_run_task(const char *op, Oid heap, const char *arg,
							   Oid userid, char **errmsg);

typedef struct TaskPayload
{
	Oid			dboid;
	Oid			userid;			/* the task runs as this role */
	Oid			loginid;		/* and logs in as this one (userid unless NOLOGIN) */
	Oid			heap;
	int64		taskId;
	char		op[16];
	char		arg[32];
} TaskPayload;

StaticAssertDecl(sizeof(TaskPayload) <= BGW_EXTRALEN, "lake_sync task payload too large");

static int64 TaskCounter = 0;

/* encoding of forwarded notices: severity FIELD_SEP message RECORD_SEP ... */
#define TASK_NOTICE_FIELD_SEP	'\x1f'
#define TASK_NOTICE_RECORD_SEP	'\x1e'

/* ---- worker side -------------------------------------------------------- */

/* first entry of unix_socket_directories, or /tmp */
static char *
first_socket_dir(void)
{
	const char *dirs = Unix_socket_directories;
	const char *comma;

	if (dirs == NULL || dirs[0] == '\0')
		return pstrdup("/tmp");
	while (*dirs == ' ')
		dirs++;
	comma = strchr(dirs, ',');
	return comma ? pnstrdup(dirs, comma - dirs) : pstrdup(dirs);
}

/*
 * Run sql as a regular client session of this database. Throws on failure.
 * Must be called outside a transaction.
 */
/*
 * libpq notice receiver of the task session: keep NOTICE / INFO / WARNING
 * messages so the caller can re-raise them. arg is a StringInfo allocated in
 * TopMemoryContext, so appending is safe outside a transaction.
 */
static void
collect_notice(void *arg, const PGresult *res)
{
	StringInfo	buf = (StringInfo) arg;
	const char *sev = PQresultErrorField(res, PG_DIAG_SEVERITY_NONLOCALIZED);
	const char *msg = PQresultErrorField(res, PG_DIAG_MESSAGE_PRIMARY);

	if (buf == NULL || sev == NULL || msg == NULL)
		return;
	if (strcmp(sev, "NOTICE") != 0 && strcmp(sev, "INFO") != 0 &&
		strcmp(sev, "WARNING") != 0)
		return;
	appendStringInfo(buf, "%s%c%s%c", sev, TASK_NOTICE_FIELD_SEP, msg, TASK_NOTICE_RECORD_SEP);
}

static void
run_via_libpq(const TaskPayload *p, const char *sql, StringInfo notices)
{
	char	   *dbname;
	char	   *username;
	char	   *setrole = NULL;
	char	   *host;
	char		port[16];
	const char *keys[6];
	const char *vals[6];
	PGconn	   *conn;
	PGresult   *res;

	/* catalog lookups need a transaction; keep the strings past its end */
	StartTransactionCommand();
	{
		MemoryContext old = MemoryContextSwitchTo(TopMemoryContext);
		char	   *d = get_database_name(p->dboid);

		if (d == NULL)
			elog(ERROR, "lake_sync: database %u does not exist", p->dboid);
		dbname = pstrdup(d);
		username = pstrdup(GetUserNameFromId(p->loginid, false));
		if (p->loginid != p->userid)
			setrole = psprintf("SET ROLE %s",
							   quote_identifier(GetUserNameFromId(p->userid, false)));
		host = first_socket_dir();
		MemoryContextSwitchTo(old);
	}
	CommitTransactionCommand();

	snprintf(port, sizeof(port), "%d", PostPortNumber);
	keys[0] = "host";				vals[0] = host;
	keys[1] = "port";				vals[1] = port;
	keys[2] = "dbname";			vals[2] = dbname;
	keys[3] = "user";				vals[3] = username;
	keys[4] = "application_name";	vals[4] = "pg_lake_sync task";
	keys[5] = NULL;					vals[5] = NULL;

	conn = PQconnectdbParams(keys, vals, 0);
	if (conn == NULL || PQstatus(conn) != CONNECTION_OK)
	{
		char	   *m = pstrdup(conn ? PQerrorMessage(conn) : "out of memory");

		if (conn)
			PQfinish(conn);
		elog(ERROR, "lake_sync: could not connect back to database \"%s\": %s", dbname, m);
	}

	PQsetNoticeReceiver(conn, collect_notice, notices);

	/*
	 * On its own, not in front of the CALL: a multi-statement query runs in one
	 * implicit transaction block, where the procedure could not COMMIT.
	 */
	if (setrole != NULL)
	{
		res = PQexec(conn, setrole);
		if (PQresultStatus(res) != PGRES_COMMAND_OK)
		{
			const char *primary = PQresultErrorField(res, PG_DIAG_MESSAGE_PRIMARY);
			char	   *m = pstrdup(primary ? primary : PQerrorMessage(conn));

			PQclear(res);
			PQfinish(conn);
			elog(ERROR, "lake_sync: the task session (user \"%s\") cannot switch to the calling role: %s",
				 username, m);
		}
		PQclear(res);
	}

	res = PQexec(conn, sql);
	if (PQresultStatus(res) != PGRES_COMMAND_OK && PQresultStatus(res) != PGRES_TUPLES_OK)
	{
		const char *primary = PQresultErrorField(res, PG_DIAG_MESSAGE_PRIMARY);
		char	   *m = pstrdup(primary ? primary : PQerrorMessage(conn));

		PQclear(res);
		PQfinish(conn);
		elog(ERROR, "%s", m);
	}
	PQclear(res);
	PQfinish(conn);
}

void
lake_sync_task_main(Datum main_arg)
{
	TaskPayload p;
	bool		ok = true;
	char	   *msg = NULL;
	MemoryContext ctx;
	Oid			types[3] = {INT8OID, BOOLOID, TEXTOID};
	Datum		values[3];
	char		nulls[3] = {' ', ' ', ' '};
	StringInfo	notices;

	pqsignal(SIGTERM, die);
	BackgroundWorkerUnblockSignals();

	memcpy(&p, MyBgworkerEntry->bgw_extra, sizeof(p));
	BackgroundWorkerInitializeConnectionByOid(p.dboid, p.loginid, 0);
	ctx = CurrentMemoryContext;
	{
		MemoryContext old = MemoryContextSwitchTo(TopMemoryContext);

		notices = makeStringInfo();
		MemoryContextSwitchTo(old);
	}

	PG_TRY();
	{
		StringInfoData sql;

		initStringInfo(&sql);
		if (strcmp(p.op, "create") == 0)
			appendStringInfo(&sql, "CALL lake_sync.create_sync_proc(%u::oid::regclass, %s)",
							 p.heap, quote_literal_cstr(p.arg[0] ? p.arg : "duckdb"));
		else if (strcmp(p.op, "reset") == 0)
			appendStringInfo(&sql, "CALL lake_sync.reset_sync_proc(%u::oid::regclass)", p.heap);
		else if (strcmp(p.op, "force") == 0)
			appendStringInfo(&sql, "CALL lake_sync.force_sync_proc(%u::oid::regclass, %d, 0::bigint)",
							 p.heap, p.arg[0] ? atoi(p.arg) : 1000);
		else
			elog(ERROR, "lake_sync: unknown task \"%s\"", p.op);

		pgstat_report_activity(STATE_RUNNING, sql.data);
		run_via_libpq(&p, sql.data, notices);
		pgstat_report_activity(STATE_IDLE, NULL);
	}
	PG_CATCH();
	{
		ErrorData  *edata;

		MemoryContextSwitchTo(ctx);
		edata = CopyErrorData();
		FlushErrorState();
		if (IsTransactionState())
			AbortCurrentTransaction();
		ok = false;
		msg = pstrdup(edata->message);
		FreeErrorData(edata);
	}
	PG_END_TRY();

	/* report the outcome to the waiting caller */
	values[0] = Int64GetDatum(p.taskId);
	values[1] = BoolGetDatum(ok);
	if (msg != NULL)
		values[2] = CStringGetTextDatum(msg);
	else if (ok && notices->len > 0)
		values[2] = CStringGetTextDatum(notices->data);	/* re-raised by the caller */
	else
	{
		values[2] = (Datum) 0;
		nulls[2] = 'n';
	}

	SetCurrentStatementStartTimestamp();
	StartTransactionCommand();
	SPI_connect();
	PushActiveSnapshot(GetTransactionSnapshot());
	/*
	 * Clean up here, in the worker's own session, so that the caller only has to
	 * SELECT: a row with the same id (pid reuse) and results nobody collected.
	 */
	{
		Oid			delTypes[1] = {INT8OID};
		Datum		delValues[1];

		delValues[0] = Int64GetDatum(p.taskId);
		SPI_execute_with_args("DELETE FROM lake_sync.task_results WHERE task_id = $1 OR finished_at < now() - interval '5 minutes'",
							  1, delTypes, delValues, NULL, false, 0);
	}
	SPI_execute_with_args("INSERT INTO lake_sync.task_results (task_id, ok, message) VALUES ($1, $2, $3)",
						  3, types, values, nulls, false, 0);
	PopActiveSnapshot();
	SPI_finish();
	CommitTransactionCommand();

	proc_exit(0);
}

/* ---- caller side -------------------------------------------------------- */

static bool
role_can_login(Oid roleid)
{
	HeapTuple	tup = SearchSysCache1(AUTHOID, ObjectIdGetDatum(roleid));
	bool		canLogin = false;

	if (HeapTupleIsValid(tup))
	{
		canLogin = ((Form_pg_authid) GETSTRUCT(tup))->rolcanlogin;
		ReleaseSysCache(tup);
	}
	return canLogin;
}

/*
 * The role the task worker logs in as: the calling role itself when it may log
 * in, else the session user, else the authenticated user (who did log in). The
 * worker switches to the calling role with SET ROLE afterwards, which the
 * session user may do, since it switched to that role itself. Must be called
 * inside a transaction (syscache).
 */
static Oid
task_login_role(Oid userid)
{
	if (role_can_login(userid))
		return userid;
	if (role_can_login(GetSessionUserId()))
		return GetSessionUserId();
	return GetAuthenticatedUserId();
}

/* re-raise the notices a successful task collected in the worker's session */
static void
replay_task_notices(char *s)
{
	char	   *rec = s;

	while (rec != NULL && *rec != '\0')
	{
		char	   *end = strchr(rec, TASK_NOTICE_RECORD_SEP);
		char	   *sep;
		int			level = NOTICE;

		if (end != NULL)
			*end = '\0';
		sep = strchr(rec, TASK_NOTICE_FIELD_SEP);
		if (sep != NULL)
		{
			*sep = '\0';
			if (strcmp(rec, "WARNING") == 0)
				level = WARNING;
			else if (strcmp(rec, "INFO") == 0)
				level = INFO;
			rec = sep + 1;
		}
		ereport(level, (errmsg_internal("%s", rec)));
		rec = (end != NULL) ? end + 1 : NULL;
	}
}

/* read (and consume) the worker's outcome; must run inside a transaction */
static bool
read_task_result(int64 taskId, char **errmsg)
{
	MemoryContext callerCtx = CurrentMemoryContext;
	Oid			types[1] = {INT8OID};
	Datum		values[1];
	bool		ok = false;
	int			rc;
	char	   *notices = NULL;

	if (SPI_connect() != SPI_OK_CONNECT)
	{
		*errmsg = pstrdup("lake_sync: SPI_connect failed");
		return false;
	}

	/*
	 * Read only on purpose. The caller may be a plpgsql loop (rebuild_sync_tables)
	 * that runs several tasks in one transaction; a write here would give it an xid
	 * and the next task would be rejected as "already written". Rows nobody
	 * collected are removed by the worker in its own session.
	 *
	 * The worker committed after the caller's snapshot was taken, so look with a
	 * fresh one.
	 */
	values[0] = Int64GetDatum(taskId);
	PushActiveSnapshot(GetLatestSnapshot());
	rc = SPI_execute_with_args("SELECT ok, message FROM lake_sync.task_results WHERE task_id = $1",
							   1, types, values, NULL, true, 0);
	PopActiveSnapshot();
	if (rc == SPI_OK_SELECT &&
		SPI_processed == 1)
	{
		bool		isnull;
		char	   *m;

		ok = DatumGetBool(SPI_getbinval(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 1, &isnull));
		m = SPI_getvalue(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 2);
		if (!ok)
			*errmsg = MemoryContextStrdup(callerCtx, m ? m : "lake_sync task failed");
		else if (m != NULL)
			notices = MemoryContextStrdup(callerCtx, m);
	}
	else
		*errmsg = MemoryContextStrdup(callerCtx,
									  "lake_sync task finished without a result (worker crashed?)");
	SPI_finish();
	if (notices != NULL)
		replay_task_notices(notices);
	return ok;
}

/*
 * Run one task and wait for it. Returns true on success; on failure returns
 * false with a palloc'd message in *errmsg. Does not throw for task errors.
 * Must be called inside a transaction (it reads the result with SPI).
 */
bool
lake_sync_run_task(const char *op, Oid heap, const char *arg, Oid userid, char **errmsg)
{
	TaskPayload payload;
	BackgroundWorker worker;
	BackgroundWorkerHandle *handle;
	volatile BgwHandleStatus status = BGWH_NOT_YET_STARTED;
	pid_t		pid;

	*errmsg = NULL;
	if (strcmp(op, "create") != 0 && strcmp(op, "reset") != 0 && strcmp(op, "force") != 0)
	{
		*errmsg = psprintf("lake_sync: unknown task \"%s\"", op);
		return false;
	}
	if (arg != NULL && strlen(arg) >= sizeof(payload.arg))
	{
		*errmsg = pstrdup("lake_sync: task argument too long");
		return false;
	}

	memset(&payload, 0, sizeof(payload));
	payload.dboid = MyDatabaseId;
	payload.userid = userid;
	payload.loginid = task_login_role(userid);
	payload.heap = heap;
	payload.taskId = ((int64) MyProcPid << 32) | (++TaskCounter & 0xFFFFFFFF);
	strlcpy(payload.op, op, sizeof(payload.op));
	if (arg != NULL)
		strlcpy(payload.arg, arg, sizeof(payload.arg));

	memset(&worker, 0, sizeof(worker));
	worker.bgw_flags = BGWORKER_SHMEM_ACCESS | BGWORKER_BACKEND_DATABASE_CONNECTION;
	worker.bgw_start_time = BgWorkerStart_RecoveryFinished;
	worker.bgw_restart_time = BGW_NEVER_RESTART;
	snprintf(worker.bgw_library_name, BGW_MAXLEN, "pg_lake_sync");
	snprintf(worker.bgw_function_name, BGW_MAXLEN, "lake_sync_task_main");
	snprintf(worker.bgw_name, BGW_MAXLEN, "pg_lake_sync %s task", op);
	snprintf(worker.bgw_type, BGW_MAXLEN, "pg_lake_sync task");
	worker.bgw_notify_pid = MyProcPid;
	memcpy(worker.bgw_extra, &payload, sizeof(payload));

	if (!RegisterDynamicBackgroundWorker(&worker, &handle))
	{
		*errmsg = pstrdup("lake_sync: could not register a background worker (increase max_worker_processes)");
		return false;
	}

	PG_TRY();
	{
		status = WaitForBackgroundWorkerStartup(handle, &pid);
		if (status == BGWH_STARTED)
			status = WaitForBackgroundWorkerShutdown(handle);
	}
	PG_CATCH();
	{
		/* cancelled while waiting: do not leave the task running */
		TerminateBackgroundWorker(handle);
		PG_RE_THROW();
	}
	PG_END_TRY();

	if (status == BGWH_POSTMASTER_DIED)
	{
		*errmsg = pstrdup("lake_sync: postmaster died while waiting for a task");
		return false;
	}

	return read_task_result(payload.taskId, errmsg);
}

/* lake_sync.run_task(op text, heap regclass, arg text) */
Datum
pg_lake_sync_run_task(PG_FUNCTION_ARGS)
{
	char	   *op = text_to_cstring(PG_GETARG_TEXT_PP(0));
	Oid			heap = PG_GETARG_OID(1);
	char	   *arg = PG_ARGISNULL(2) ? NULL : text_to_cstring(PG_GETARG_TEXT_PP(2));
	char	   *err = NULL;

	if (GetTopTransactionIdIfAny() != InvalidTransactionId)
		ereport(ERROR,
				(errcode(ERRCODE_ACTIVE_SQL_TRANSACTION),
				 errmsg("lake_sync task cannot run in a transaction that has already written"),
				 errhint("Call it in its own transaction, after the table creation has committed.")));

	if (!lake_sync_run_task(op, heap, arg, GetUserId(), &err))
		ereport(ERROR,
				(errcode(ERRCODE_INTERNAL_ERROR),
				 errmsg_internal("%s", err ? err : "lake_sync task failed")));
	PG_RETURN_VOID();
}
