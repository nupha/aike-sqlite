// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright (c) 2026 John Ray <996351336@qq.com>

//! Database class + per-DB worker (open, close, execute, query, queryOne, begin, serialize)

use std::{
    collections::{HashMap, VecDeque},
    sync::mpsc::{Receiver, sync_channel},
    thread,
};

use rusqlite::{Connection, OpenFlags};
use zuqe_zapi::{
    macros::{zq_class, zq_class_impl, zq_method, zq_static_method},
    *,
};

use crate::{
    SqlIter,
    transaction::{JSTransaction, Transaction},
    util::{
        build_changes, build_row, js_args_to_sqlite, row_values, sqlite_err_msg, throw_sqlite_error,
    },
    worker::Worker,
};

// ── Job types for the worker ──

#[derive(Debug, Clone)]
pub enum JobKind {
    Execute {
        sql: String,
        params: Vec<rusqlite::types::Value>,
    },
    /// Start a query and save the cursor for lazy iteration
    QueryStart {
        sql: String,
        params: Vec<rusqlite::types::Value>,
    },
    /// Fetch up to `max_rows` rows from an active query cursor in one job, so
    /// a scan costs one queue hop per batch instead of one per row.
    FetchRows {
        query_id: u64,
        max_rows: usize,
    },
    /// Drop a query cursor without draining it (fire-and-forget, no result)
    CancelQuery {
        query_id: u64,
    },
    QueryOne {
        sql: String,
        params: Vec<rusqlite::types::Value>,
    },
    Begin {
        kind: Option<String>,
    },
    Commit {
        tx_id: u32,
    },
    Rollback {
        tx_id: u32,
    },
    Savepoint {
        name: String,
    },
    ReleaseSavepoint {
        name: String,
    },
    RollbackToSavepoint {
        name: String,
    },
    Serialize {
        name: Option<String>,
    },
    LoadExtension {
        path: String,
    },
    FileControl {
        cmd: i32,
        val: i64,
    },
    Close,
}

#[derive(Debug)]
pub enum JobResult {
    /// The statement was stashed in its queued transaction block: no reply was
    /// sent and none may be — the caller's promise settles on replay, when the
    /// statement really runs. Returned only so `process_job` has an answer to
    /// hand back; it never reaches a reply channel or the JS side.
    Deferred,
    Execute {
        changes: usize,
        last_insert_rowid: i64,
    },
    /// Query started, returns query_id and column names
    QueryStart {
        query_id: u64,
        column_names: Vec<String>,
    },
    /// A batch of rows from the cursor. `exhausted` means the cursor ran dry
    /// within this batch, so no further fetch is needed — a short batch is not
    /// by itself the end of the stream. One reply carries up to the
    /// `max_rows` the caller asked for, which is what keeps a scan's
    /// queue-hop count proportional to batches, not rows.
    Rows {
        query_id: u64,
        rows: Vec<Vec<rusqlite::types::Value>>,
        exhausted: bool,
    },
    QueryOne {
        row: Option<Vec<rusqlite::types::Value>>,
        column_names: Vec<String>,
    },
    Begin {
        tx_id: u32,
    },
    Commit,
    Rollback,
    Savepoint,
    ReleaseSavepoint,
    RollbackToSavepoint,
    Serialize {
        data: Vec<u8>,
    },
    LoadExtension,
    FileControl,
    Error(String),
    Closed,
}

/// Per-job one-shot reply channel: a zapi wake channel, so the worker's
/// `send` wakes the parked event loop and the JS side never blocks on it.
/// `None` for fire-and-forget (close, CancelQuery) and — until replay — for a
/// statement buffered in a queued transaction block, whose reply travels with
/// the job and settles when that statement actually runs.
#[derive(Debug)]
pub struct Job {
    pub(crate) kind: JobKind,
    pub(crate) tnx_id: Option<u32>,
    pub(crate) reply: Option<ZqWakeSender<JobResult>>,
}

impl Job {
    pub(crate) fn new(kind: JobKind, tnx_id: Option<u32>) -> Self {
        Self {
            kind,
            tnx_id,
            reply: None,
        }
    }
}

/// Holds a live query cursor for lazy row iteration.
///
/// # Safety
///
/// We store Statement in a Box and use raw pointer manipulation to give it
/// 'static lifetime. This is safe because:
/// 1. The Box is owned by WorkerState and dropped before the Connection
/// 2. All access happens on the same worker thread
/// 3. Each cursor is independent; a cursor is removed only when its
///    iteration completes (so concurrent queries never cancel each other)
struct ActiveQuery {
    /// Boxed statement with 'static lifetime (safe because Box owns it on same thread).
    ///
    /// Kept as an owning field even though the code never reads it directly: the
    /// `rows` iterator borrows this statement's memory, so dropping `stmt` would
    /// dangle `rows`. `#[allow(dead_code)]` documents that it is load-bearing.
    #[allow(dead_code)]
    stmt: Box<rusqlite::Statement<'static>>,
    /// Current row iterator, None after iteration completes
    rows: Option<rusqlite::Rows<'static>>,
    column_names: Vec<String>,
}

impl Drop for ActiveQuery {
    fn drop(&mut self) {
        // Drop rows first (it borrows stmt), then stmt
        self.rows.take();
        // stmt is dropped by Box automatically
    }
}

struct WorkerState {
    conn: Connection,
    active_tx: Option<u32>,
    pending_tranxs: VecDeque<TxBlock>,
    /// Live lazy query cursors keyed by query_id (one per active db.query()).
    active_queries: HashMap<u64, ActiveQuery>,
    next_query_id: u64,
    next_tx_id: u32,
}

struct TxBlock {
    id: u32,
    kind: Option<String>,
    jobs: VecDeque<Job>,
}

pub struct DatabasePayload {
    worker: Worker,
    safe_integers: bool,
    strict: bool,
}

impl ZqGcTrace for DatabasePayload {
    fn trace(&self, _: &mut ZqGcTraceCtx) {}
}

// ── Worker thread ──

/// Deliver `msg` as the open/deserialize failure on the first queued job.
fn reject_first_job(rx: &Receiver<Job>, msg: String) {
    if let Ok(mut job) = rx.recv()
        && let Some(reply) = job.reply.take()
    {
        let _ = reply.send(JobResult::Error(msg));
    }
}

fn worker_thread(rx: Receiver<Job>, path: String, flags: OpenFlags) {
    let conn = match Connection::open_with_flags(&path, flags) {
        Ok(c) => c,
        Err(e) => {
            reject_first_job(&rx, sqlite_err_msg(&e));
            return;
        }
    };
    if path != ":memory:" && !path.starts_with("file::memory:") {
        let _ = conn.execute_batch("PRAGMA journal_mode = WAL; PRAGMA busy_timeout = 5000;");
    }
    let state = WorkerState {
        conn,
        active_tx: None,
        pending_tranxs: VecDeque::new(),
        active_queries: HashMap::new(),
        next_query_id: 1u64,
        next_tx_id: 1u32,
    };
    run_worker_loop(rx, state);
}

/// Drain jobs, replying on each job's own reply channel. Shared by the
/// path-based worker and the deserialize worker so the reply protocol
/// cannot drift between them.
fn run_worker_loop(rx: Receiver<Job>, mut state: WorkerState) {
    while let Ok(mut job) = rx.recv() {
        if let JobKind::CancelQuery { query_id } = job.kind {
            state.active_queries.remove(&query_id);
            continue;
        }
        // The reply is handed to process_job rather than sent here: a statement
        // deferred into a queued block takes the channel with it, and only the
        // replay (or the close that discards the block) settles its caller.
        let mut reply = job.reply.take();
        let result = process_job(&mut state, job, &mut reply);
        let closed = matches!(result, JobResult::Closed);
        if let Some(r) = reply {
            let _ = r.send(result);
        }
        if closed {
            break;
        }
    }
}

fn process_job(
    state: &mut WorkerState,
    mut job: Job,
    reply: &mut Option<ZqWakeSender<JobResult>>,
) -> JobResult {
    // Autocommit statements are refused while a transaction owns the
    // connection. Run bare, they would silently join that transaction — their
    // fate tied to someone else's rollback — and SQLite gives no way to exempt
    // a single statement from the open BEGIN. Explicit blocks keep their two
    // lanes (queued ones defer, the active one runs), so a bare statement here
    // is a mistake worth throwing on rather than absorbing.
    if matches!(
        job.kind,
        JobKind::Execute { .. } | JobKind::QueryStart { .. } | JobKind::QueryOne { .. }
    ) && job.tnx_id.is_none()
        && state.active_tx.is_some()
    {
        return JobResult::Error(
            "a transaction is active: autocommit statements are not allowed; \
             run it on the transaction (db.begin()) or retry once it commits"
                .to_string(),
        );
    }

    // A statement whose transaction block is queued behind the active one is
    // stashed there, not run: it keeps the reply channel, so its caller keeps
    // waiting and settles on replay — never with a `changes: 0` the database
    // did not produce, and never losing the error the replay discovers.
    if matches!(job.kind, JobKind::Execute { .. } | JobKind::QueryOne { .. })
        && let Some(id) = job.tnx_id
        && state.active_tx != Some(id)
        && let Some(i) = state.pending_tranxs.iter().position(|b| b.id == id)
    {
        job.reply = reply.take();
        state.pending_tranxs[i].jobs.push_back(job);
        return JobResult::Deferred;
    }

    match job.kind {
        JobKind::Execute { sql, params } => execute_statement(state, &sql, &params),
        // The cursor API is synchronous (worker.call): a queued block cannot
        // hand back a cursor that only becomes real after promotion, and
        // blocking the JS thread until then would deadlock the very commit
        // that should promote it. Refuse instead.
        JobKind::QueryStart { sql, params } => {
            if is_queued_tx(state, job.tnx_id) {
                JobResult::Error(
                    "transaction is queued behind another; query it once it is active".to_string(),
                )
            } else {
                handle_query_start(state, &sql, &params)
            }
        }
        JobKind::FetchRows { query_id, max_rows } => handle_fetch_rows(state, query_id, max_rows),
        // Filtered out in the worker loop before reaching process_job.
        JobKind::CancelQuery { query_id } => JobResult::Rows {
            query_id,
            rows: Vec::new(),
            exhausted: true,
        },
        JobKind::QueryOne { sql, params } => handle_query_one(state, &sql, &params),
        JobKind::Begin { kind } => {
            let kind_str = kind.unwrap_or_else(|| "deferred".to_string());
            let tx_id = state.next_tx_id;
            state.next_tx_id += 1;
            if state.active_tx.is_none() {
                match state.conn.execute_batch(&format!("BEGIN {kind_str}")) {
                    Ok(()) => {
                        state.active_tx = Some(tx_id);
                        JobResult::Begin { tx_id }
                    }
                    Err(e) => JobResult::Error(sqlite_err_msg(&e)),
                }
            } else {
                state.pending_tranxs.push_back(TxBlock {
                    id: tx_id,
                    kind: Some(kind_str),
                    jobs: VecDeque::new(),
                });
                JobResult::Begin { tx_id }
            }
        }
        JobKind::Commit { tx_id } => {
            if state.active_tx == Some(tx_id) {
                match state.conn.execute_batch("COMMIT") {
                    Ok(()) => {
                        state.active_tx = None;
                        promote_pending(state);
                        JobResult::Commit
                    }
                    Err(e) => JobResult::Error(sqlite_err_msg(&e)),
                }
            } else {
                JobResult::Error("transaction not active".to_string())
            }
        }
        JobKind::Rollback { tx_id } => {
            if state.active_tx == Some(tx_id) {
                match state.conn.execute_batch("ROLLBACK") {
                    Ok(()) => {
                        state.active_tx = None;
                        promote_pending(state);
                        JobResult::Rollback
                    }
                    Err(e) => JobResult::Error(sqlite_err_msg(&e)),
                }
            } else {
                JobResult::Error("transaction not active".to_string())
            }
        }
        JobKind::Savepoint { name } => match state.conn.execute_batch(&format!("SAVEPOINT {name}"))
        {
            Ok(()) => JobResult::Savepoint,
            Err(e) => JobResult::Error(sqlite_err_msg(&e)),
        },
        JobKind::ReleaseSavepoint { name } => {
            match state.conn.execute_batch(&format!("RELEASE {name}")) {
                Ok(()) => JobResult::ReleaseSavepoint,
                Err(e) => JobResult::Error(sqlite_err_msg(&e)),
            }
        }
        JobKind::RollbackToSavepoint { name } => {
            match state.conn.execute_batch(&format!("ROLLBACK TO {name}")) {
                Ok(()) => JobResult::RollbackToSavepoint,
                Err(e) => JobResult::Error(sqlite_err_msg(&e)),
            }
        }
        JobKind::Serialize { name } => match serialize_database(&state.conn, name.as_deref()) {
            Ok(data) => JobResult::Serialize { data },
            Err(e) => JobResult::Error(sqlite_err_msg(&e)),
        },
        JobKind::LoadExtension { path } => {
            match unsafe { state.conn.load_extension(&path, Option::<&str>::None) } {
                Ok(()) => JobResult::LoadExtension,
                Err(e) => JobResult::Error(sqlite_err_msg(&e)),
            }
        }
        JobKind::FileControl { cmd, val } => file_control_impl(&state.conn, cmd, val),
        JobKind::Close => {
            // Statements buffered in queued blocks can never run now: settle
            // their callers instead of leaving those promises pending forever.
            for tnx in state.pending_tranxs.drain(..) {
                for mut job in tnx.jobs {
                    if let Some(r) = job.reply.take() {
                        let _ = r.send(JobResult::Error("database is closed".to_string()));
                    }
                }
            }
            JobResult::Closed
        }
    }
}

/// True when `tx_id` names a block queued behind the active transaction.
fn is_queued_tx(state: &WorkerState, tx_id: Option<u32>) -> bool {
    let Some(id) = tx_id else {
        return false;
    };
    state.active_tx != Some(id) && state.pending_tranxs.iter().any(|b| b.id == id)
}

fn file_control_impl(conn: &Connection, cmd: i32, val: i64) -> JobResult {
    let mut v = val;
    let rc = unsafe {
        rusqlite::ffi::sqlite3_file_control(
            conn.handle(),
            c"main".as_ptr(),
            cmd,
            &mut v as *mut i64 as *mut std::ffi::c_void,
        )
    };
    if rc == rusqlite::ffi::SQLITE_OK {
        JobResult::FileControl
    } else {
        JobResult::Error(format!("file_control failed with code {rc}"))
    }
}

fn to_sql_params(params: &[rusqlite::types::Value]) -> Vec<Box<dyn rusqlite::types::ToSql>> {
    params
        .iter()
        .map(|p| -> Box<dyn rusqlite::types::ToSql> {
            match p {
                rusqlite::types::Value::Null => Box::new(rusqlite::types::Value::Null),
                rusqlite::types::Value::Integer(i) => Box::new(*i),
                rusqlite::types::Value::Real(r) => Box::new(*r),
                rusqlite::types::Value::Text(s) => Box::new(s.clone()),
                rusqlite::types::Value::Blob(b) => Box::new(b.clone()),
            }
        })
        .collect()
}

fn to_refs(params: &[Box<dyn rusqlite::types::ToSql>]) -> Vec<&dyn rusqlite::types::ToSql> {
    params.iter().map(|p| p.as_ref()).collect()
}

fn execute_statement(
    state: &mut WorkerState,
    sql: &str,
    params: &[rusqlite::types::Value],
) -> JobResult {
    let mut stmt = match state.conn.prepare(sql) {
        Ok(s) => s,
        Err(e) => return JobResult::Error(sqlite_err_msg(&e)),
    };
    let p = to_sql_params(params);
    let refs = to_refs(&p);
    match stmt.execute(refs.as_slice()) {
        Ok(changes) => JobResult::Execute {
            changes,
            last_insert_rowid: state.conn.last_insert_rowid(),
        },
        Err(e) => JobResult::Error(sqlite_err_msg(&e)),
    }
}

/// Start a query and save the cursor for lazy row-by-row iteration.
/// Returns QueryStart with query_id and column_names.
fn handle_query_start(
    state: &mut WorkerState,
    sql: &str,
    params: &[rusqlite::types::Value],
) -> JobResult {
    let query_id = state.next_query_id;
    state.next_query_id += 1;

    let stmt = match state.conn.prepare(sql) {
        Ok(s) => s,
        Err(e) => {
            return JobResult::Error(sqlite_err_msg(&e));
        }
    };
    let column_names: Vec<String> = (0..stmt.column_count())
        .filter_map(|i| stmt.column_name(i).ok().map(|s| s.to_string()))
        .collect();
    let p = to_sql_params(params);
    let refs = to_refs(&p);

    // Safety: We Box the stmt to give it 'static lifetime, then get a raw pointer
    // to create the Rows iterator. The Box is stored in WorkerState and dropped
    // before Connection, so the borrow chain is valid on the same thread.
    //
    // The cast is what erases the lifetime: `Box::into_raw` yields a pointer to
    // `Statement<'a>` borrowed from `state`, and `Box::from_raw` alone would infer
    // that same `'a`, which cannot outlive the function. clippy's
    // `unnecessary_cast` compares types with lifetimes elided and so calls it
    // redundant; dropping it is a compile error (E0133/E0311).
    #[allow(clippy::unnecessary_cast)]
    let mut stmt_box: Box<rusqlite::Statement<'static>> = unsafe {
        Box::from_raw(Box::into_raw(Box::new(stmt)) as *mut rusqlite::Statement<'static>)
    };
    // Get a mutable reference to create rows
    let stmt_ref: &mut rusqlite::Statement<'static> = &mut stmt_box;

    let row_iter = match stmt_ref.query(refs.as_slice()) {
        Ok(r) => r,
        Err(e) => return JobResult::Error(sqlite_err_msg(&e)),
    };

    // Safety: row_iter borrows stmt_ref, but we store both in the same struct
    // and the struct is dropped atomically. The borrow is valid on the same thread.
    let rows_static: rusqlite::Rows<'static> = unsafe { std::mem::transmute(row_iter) };

    state.active_queries.insert(
        query_id,
        ActiveQuery {
            stmt: stmt_box,
            rows: Some(rows_static),
            column_names: column_names.clone(),
        },
    );

    JobResult::QueryStart {
        query_id,
        column_names,
    }
}

/// One batch's outcome, computed under the cursor's borrow and acted on
/// afterwards: dropping the entry from `active_queries` needs that borrow to
/// end first.
struct Fetched {
    rows: Vec<Vec<rusqlite::types::Value>>,
    /// The cursor ran dry or broke: drop it once the reply is on its way.
    spent: bool,
    error: Option<String>,
}

/// Fetch up to `max_rows` rows from an active query cursor in one job.
///
/// A batch may be shorter than `max_rows`; `exhausted` says whether that was
/// the end of the cursor (nothing left to fetch) or simply the batch limit.
fn handle_fetch_rows(state: &mut WorkerState, query_id: u64, max_rows: usize) -> JobResult {
    let Some(query) = state.active_queries.get_mut(&query_id) else {
        return JobResult::Error(format!("no active query {query_id}"));
    };

    let fetched = match query.rows.as_mut() {
        Some(rows) => {
            let ncols = query.column_names.len();
            let mut batch = Vec::with_capacity(max_rows.min(64));
            let mut spent = false;
            let mut error = None;
            for _ in 0..max_rows {
                match rows.next() {
                    Ok(Some(row)) => batch.push(row_values(row, ncols)),
                    // End of cursor: keep what this batch already collected.
                    Ok(None) => {
                        spent = true;
                        break;
                    }
                    Err(e) => {
                        error = Some(sqlite_err_msg(&e));
                        break;
                    }
                }
            }
            Fetched {
                rows: batch,
                spent,
                error,
            }
        }
        // Iteration already complete.
        None => Fetched {
            rows: Vec::new(),
            spent: true,
            error: None,
        },
    };

    if fetched.spent || fetched.error.is_some() {
        state.active_queries.remove(&query_id);
    }
    match fetched.error {
        Some(e) => JobResult::Error(e),
        None => JobResult::Rows {
            query_id,
            rows: fetched.rows,
            exhausted: fetched.spent,
        },
    }
}

fn handle_query_one(
    state: &mut WorkerState,
    sql: &str,
    params: &[rusqlite::types::Value],
) -> JobResult {
    let mut stmt = match state.conn.prepare(sql) {
        Ok(s) => s,
        Err(e) => return JobResult::Error(sqlite_err_msg(&e)),
    };
    let column_names: Vec<String> = (0..stmt.column_count())
        .filter_map(|i| stmt.column_name(i).ok().map(|s| s.to_string()))
        .collect();
    let p = to_sql_params(params);
    let refs = to_refs(&p);
    let row_result = stmt.query_row(refs.as_slice(), |row| {
        Ok(row_values(row, column_names.len()))
    });
    match row_result {
        Ok(row) => JobResult::QueryOne {
            row: Some(row),
            column_names,
        },
        Err(rusqlite::Error::QueryReturnedNoRows) => JobResult::QueryOne {
            row: None,
            column_names,
        },
        Err(e) => JobResult::Error(sqlite_err_msg(&e)),
    }
}

fn promote_pending(state: &mut WorkerState) {
    if let Some(tnx) = state.pending_tranxs.pop_front() {
        let kind_str = tnx.kind.unwrap_or_else(|| "deferred".to_string());
        let _ = state.conn.execute_batch(&format!("BEGIN {kind_str}"));
        state.active_tx = Some(tnx.id);
        for mut job in tnx.jobs {
            // Replay is where each buffered statement's own reply settles: the
            // caller's promise stayed pending in the queue, and this is where
            // the real changes — or the real error — arrive. The replay cannot
            // defer again (this block is now the active one), so no reply
            // channel is offered to process_job.
            let reply = job.reply.take();
            let mut no_reply = None;
            let result = process_job(state, job, &mut no_reply);
            if let Some(r) = reply {
                let _ = r.send(result);
            }
        }
    }
}

fn serialize_database(conn: &Connection, name: Option<&str>) -> Result<Vec<u8>, rusqlite::Error> {
    let data = conn.serialize(name.unwrap_or("main"))?;
    Ok(data.to_vec())
}

/// Count `?` positional-parameter placeholders in a SQL string.
/// ponyta: naive character scan — a `?` inside a string literal or comment is
/// miscounted. Good enough for the common case; upgrade to a real lexer if a
/// false positive ever bites.
fn count_placeholders(sql: &str) -> usize {
    sql.bytes().filter(|&b| b == b'?').count()
}

/// Strict mode: ensure the number of bound values matches the SQL placeholder
/// count (positional `?`). Named params ($, :, @) are not positionally mapped,
/// so they are only validated by count — a mismatch throws RangeError.
fn check_strict(
    ctx: ZqCtx,
    sql: &str,
    params: &[rusqlite::types::Value],
    strict: bool,
) -> Result<(), ZqError> {
    if !strict {
        return Ok(());
    }

    let placeholders = count_placeholders(sql);
    if params.len() != placeholders {
        Err(ctx.throw_range(&format!(
            "expected {placeholders} bound parameter(s), got {}",
            params.len()
        )))
    } else {
        Ok(())
    }
}

// ── Zapi class definition ──

#[zq_class(name = "Database", payload = DatabasePayload, payload_no_gc)]
pub struct JSDatabase;

/// Runs `f` against the `this` payload; a foreign instance throws instead of
/// dereferencing it.
fn with_db_payload<'a, R>(
    ctx: ZqCtx<'a>,
    this: ZqValue<'a>,
    f: impl FnOnce(&DatabasePayload) -> Result<R, ZqError>,
) -> Result<R, ZqError> {
    JSDatabase::with_payload(this, f).ok_or_else(|| ctx.throw_type("not a Database"))?
}

#[zq_class_impl]
#[allow(non_snake_case)]
impl JSDatabase {
    fn constructor<'a>(ctx: ZqCtx<'a>, cc: ZqCallInfo) -> Result<ZqValue<'a>, ZqError> {
        if cc.is_empty() {
            return Err(ctx.throw_type("`path` is required"));
        }

        let path = cc.arg(0).string_read_utf8(ctx)?;
        let mut flags = OpenFlags::SQLITE_OPEN_READ_WRITE | OpenFlags::SQLITE_OPEN_CREATE;
        let mut safe_integers = false;
        let mut strict = false;
        if cc.len() > 1 {
            let opts = cc.arg(1);
            if !opts.is_undefined() {
                if let Ok(v) = opts.get_property_str(ctx, "readonly")
                    && !v.is_undefined()
                    && v.to_bool(ctx)?
                {
                    flags = OpenFlags::SQLITE_OPEN_READ_ONLY;
                }
                if let Ok(v) = opts.get_property_str(ctx, "readwrite")
                    && !v.is_undefined()
                    && v.to_bool(ctx)?
                {
                    flags = OpenFlags::SQLITE_OPEN_READ_WRITE;
                }
                if let Ok(v) = opts.get_property_str(ctx, "create")
                    && !v.is_undefined()
                    && !v.to_bool(ctx)?
                {
                    flags.remove(OpenFlags::SQLITE_OPEN_CREATE);
                }
                if let Ok(v) = opts.get_property_str(ctx, "safeIntegers")
                    && !v.is_undefined()
                {
                    safe_integers = v.to_bool(ctx)?;
                }
                if let Ok(v) = opts.get_property_str(ctx, "strict")
                    && !v.is_undefined()
                {
                    strict = v.to_bool(ctx)?;
                }
            }
        }
        let path_clone = path.clone();
        let (worker_tx, job_rx) = sync_channel::<Job>(100);
        thread::spawn(move || {
            worker_thread(job_rx, path_clone, flags);
        });
        let payload = DatabasePayload {
            worker: Worker::new(worker_tx),
            safe_integers,
            strict,
        };

        JSDatabase::new_instance(ctx, payload)
    }

    #[zq_method]
    fn execute<'a>(ctx: ZqCtx<'a>, cc: ZqCallInfo) -> Result<ZqValue<'a>, ZqError> {
        with_db_payload(ctx, cc.this(), |p| {
            if cc.is_empty() {
                return Err(ctx.throw_type("`sql` is required"));
            }
            let sql = cc.arg(0).string_read_utf8(ctx)?;
            let params = js_args_to_sqlite(ctx, &cc, 1)?;
            check_strict(ctx, &sql, &params, p.strict)?;
            let safe_integers = p.safe_integers;
            p.worker.promise(
                ctx,
                Job::new(JobKind::Execute { sql, params }, None),
                move |cx, result| match result {
                    JobResult::Execute {
                        changes,
                        last_insert_rowid,
                    } => build_changes(cx, changes, last_insert_rowid, safe_integers),
                    JobResult::Error(e) => Err(throw_sqlite_error(cx, e)),
                    _ => Err(cx.throw_type("unexpected result type")),
                },
            )
        })
    }

    #[zq_method]
    fn query<'a>(ctx: ZqCtx<'a>, cc: ZqCallInfo) -> Result<ZqValue<'a>, ZqError> {
        with_db_payload(ctx, cc.this(), |p| {
            if cc.is_empty() {
                return Err(ctx.throw_type("`sql` is required"));
            }
            let sql = cc.arg(0).string_read_utf8(ctx)?;
            let params = js_args_to_sqlite(ctx, &cc, 1)?;
            check_strict(ctx, &sql, &params, p.strict)?;

            let result = p
                .worker
                .call(ctx, Job::new(JobKind::QueryStart { sql, params }, None))?;

            let (query_id, column_names) = match result {
                JobResult::QueryStart {
                    query_id,
                    column_names,
                } => (query_id, column_names),
                JobResult::Error(e) => {
                    return Err(ctx.throw_type(&e));
                }
                _ => {
                    return Err(ctx.throw_type("unexpected result type"));
                }
            };

            let safe_integers = p.safe_integers;

            ctx.new_async_iterator(SqlIter::new(
                query_id,
                p.worker.clone(),
                column_names,
                safe_integers,
            ))
        })
    }

    #[zq_method]
    fn queryOne<'a>(ctx: ZqCtx<'a>, cc: ZqCallInfo) -> Result<ZqValue<'a>, ZqError> {
        with_db_payload(ctx, cc.this(), |p| {
            if cc.is_empty() {
                return Err(ctx.throw_type("`sql` is required"));
            }

            let sql = cc.arg(0).string_read_utf8(ctx)?;
            let params = js_args_to_sqlite(ctx, &cc, 1)?;
            check_strict(ctx, &sql, &params, p.strict)?;

            let safe_integers = p.safe_integers;
            p.worker.promise(
                ctx,
                Job::new(JobKind::QueryOne { sql, params }, None),
                move |cx, result| match result {
                    JobResult::QueryOne { row, column_names } => match row {
                        Some(values) => build_row(cx, &column_names, &values, safe_integers),
                        None => Ok(ZqValue::null()),
                    },
                    JobResult::Error(e) => Err(throw_sqlite_error(cx, e)),
                    _ => Err(cx.throw_type("unexpected result type")),
                },
            )
        })
    }

    #[zq_method]
    fn begin<'a>(ctx: ZqCtx<'a>, cc: ZqCallInfo) -> Result<ZqValue<'a>, ZqError> {
        with_db_payload(ctx, cc.this(), |p| {
            let kind = if !cc.is_empty() && !cc.arg(0).is_undefined() {
                Some(cc.arg(0).string_read_utf8(ctx)?)
            } else {
                None
            };
            let result = p
                .worker
                .call(ctx, Job::new(JobKind::Begin { kind }, None))?;
            match result {
                JobResult::Begin { tx_id } => JSTransaction::new_instance(
                    ctx,
                    Transaction::new(tx_id, p.worker.clone(), p.safe_integers),
                ),
                JobResult::Error(e) => Err(throw_sqlite_error(ctx, e)),
                _ => Err(ctx.throw_type("unexpected result type")),
            }
        })
    }

    #[zq_method(name = "serialize")]
    fn serialize_method<'a>(ctx: ZqCtx<'a>, cc: ZqCallInfo<'a>) -> Result<ZqValue<'a>, ZqError> {
        with_db_payload(ctx, cc.this(), |p| {
            let name = if !cc.is_empty() && !cc.arg(0).is_undefined() {
                Some(cc.arg(0).string_read_utf8(ctx)?)
            } else {
                None
            };
            p.worker.promise(
                ctx,
                Job::new(JobKind::Serialize { name }, None),
                move |cx, result| match result {
                    JobResult::Serialize { data } => {
                        ZqValue::new_buf(cx, ZqBufKind::TypedArrayUint8, &data)
                    }
                    JobResult::Error(e) => Err(throw_sqlite_error(cx, e)),
                    _ => Err(cx.throw_type("unexpected result type")),
                },
            )
        })
    }

    #[zq_static_method(name = "deserialize")]
    fn deserialize<'a>(ctx: ZqCtx<'a>, cc: ZqCallInfo<'a>) -> Result<ZqValue<'a>, ZqError> {
        if cc.is_empty() {
            return Err(ctx.throw_type("`buffer` is required"));
        }

        let buf = cc.arg(0);
        let bytes = buf.buf_bytes(ctx)?;
        // deserialize has no options argument; match the constructor default.
        let safe_integers = false;

        let (worker_tx, job_rx) = sync_channel::<Job>(100);
        thread::spawn(move || {
            let mut conn = match Connection::open_in_memory() {
                Ok(c) => c,
                Err(e) => {
                    reject_first_job(&job_rx, sqlite_err_msg(&e));
                    return;
                }
            };

            // SQLite frees (and may realloc) the buffer it is handed, so it must
            // be a sqlite3_malloc64 block: passing `bytes` crosses the allocator
            // boundary and Rust frees it too -> STATUS_HEAP_CORRUPTION.
            if let Err(e) = conn.deserialize_read_exact("main", &bytes[..], bytes.len(), false) {
                reject_first_job(&job_rx, sqlite_err_msg(&e));
                return;
            }

            run_worker_loop(
                job_rx,
                WorkerState {
                    conn,
                    active_tx: None,
                    pending_tranxs: VecDeque::new(),
                    active_queries: HashMap::new(),
                    next_query_id: 1u64,
                    next_tx_id: 1u32,
                },
            );

            // `bytes` dropped here, when this closure returns.
        });

        JSDatabase::new_instance(
            ctx,
            DatabasePayload {
                worker: Worker::new(worker_tx),
                safe_integers,
                strict: false,
            },
        )
    }

    #[zq_method(name = "loadExtension")]
    fn load_extension<'a>(ctx: ZqCtx<'a>, cc: ZqCallInfo<'a>) -> Result<ZqValue<'a>, ZqError> {
        with_db_payload(ctx, cc.this(), |p| {
            if cc.is_empty() {
                return Err(ctx.throw_type("`path` is required"));
            }

            let path = cc.arg(0).string_read_utf8(ctx)?;
            p.worker.promise(
                ctx,
                Job::new(JobKind::LoadExtension { path }, None),
                move |cx, result| match result {
                    JobResult::LoadExtension => Ok(ZqValue::undefined()),
                    JobResult::Error(e) => Err(throw_sqlite_error(cx, e)),
                    _ => Err(cx.throw_type("unexpected result type")),
                },
            )
        })
    }

    #[zq_method(name = "fileControl")]
    fn file_control<'a>(ctx: ZqCtx<'a>, cc: ZqCallInfo<'a>) -> Result<ZqValue<'a>, ZqError> {
        with_db_payload(ctx, cc.this(), |p| {
            if cc.is_empty() {
                return Err(ctx.throw_type("`cmd` is required"));
            }

            let cmd = cc.arg(0).to_i64(ctx)? as i32;
            let val = if cc.len() > 1 && !cc.arg(1).is_undefined() {
                cc.arg(1).to_i64(ctx)?
            } else {
                0
            };
            p.worker.promise(
                ctx,
                Job::new(JobKind::FileControl { cmd, val }, None),
                move |cx, result| match result {
                    JobResult::FileControl => Ok(ZqValue::undefined()),
                    JobResult::Error(e) => Err(throw_sqlite_error(cx, e)),
                    _ => Err(cx.throw_type("unexpected result type")),
                },
            )
        })
    }

    #[zq_method(name = "close")]
    fn close<'a>(ctx: ZqCtx<'a>, cc: ZqCallInfo<'a>) -> Result<ZqValue<'a>, ZqError> {
        with_db_payload(ctx, cc.this(), |p| {
            let throw_on_error = if !cc.is_empty() {
                cc.arg(0).to_bool(ctx)?
            } else {
                false
            };

            if !p.worker.try_send(Job::new(JobKind::Close, None)) && throw_on_error {
                return Err(ctx.throw_type("worker closed"));
            }

            Ok(ZqValue::undefined())
        })
    }
}
