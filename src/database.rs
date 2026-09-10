// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright (c) 2025-2026 John Ray <996351336@qq.com>

//! Database class + per-DB worker (open, close, execute, query, queryOne, begin, serialize)

use std::{collections::VecDeque, thread};

use crossbeam_channel::{bounded, Receiver, Sender};
use rusqlite::{Connection, OpenFlags};
use zuqe_zapi::*;
use zuqe_zapi_macros::{zq_class, zq_class_impl, zq_method, zq_static_method};

use crate::{
    transaction::{JSTransaction, Transaction},
    util::{self, build_changes, js_args_to_sqlite, sqlite_err_msg, throw_sqlite_error},
    SqlIter,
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
        tx_id: Option<u32>,
    },
    /// Fetch the next row from an active query cursor
    FetchNextRow {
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
    Execute {
        changes: usize,
        last_insert_rowid: i64,
    },
    /// Query started, returns query_id and column names
    QueryStart {
        query_id: u64,
        column_names: Vec<String>,
    },
    /// A single row fetched from the cursor, or None if done
    QueryRow {
        query_id: u64,
        row: Option<Vec<rusqlite::types::Value>>,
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
    Savepoint {
        name: String,
    },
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

#[derive(Debug, Clone)]
pub struct Job {
    pub kind: JobKind,
    pub tnx_id: Option<u32>,
}

/// Holds the active query cursor for lazy row iteration.
///
/// # Safety
///
/// We store Statement in a Box and use raw pointer manipulation to give it
/// 'static lifetime. This is safe because:
/// 1. The Box is owned by WorkerState and dropped before the Connection
/// 2. All access happens on the same worker thread
/// 3. The cursor is invalidated (dropped) when a new query starts
struct ActiveQuery {
    query_id: u64,
    /// Boxed statement with 'static lifetime (safe because Box owns it on same thread)
    stmt: Box<rusqlite::Statement<'static>>,
    /// Pointer to the statement used by rows (same as stmt ptr, but typed as 'static)
    stmt_ptr: *mut rusqlite::Statement<'static>,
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
    safe_integers: bool,
    active_tx: Option<u32>,
    pending_tranxs: VecDeque<TxBlock>,
    savepoint_counter: u32,
    /// Currently active lazy query cursor (only one at a time)
    active_query: Option<ActiveQuery>,
    next_query_id: u64,
    next_tx_id: u32,
}

struct TxBlock {
    id: u32,
    kind: Option<String>,
    jobs: VecDeque<Job>,
}

pub struct DatabasePayload {
    worker_tx: Sender<Job>,
    worker_rx: Receiver<JobResult>,
    safe_integers: bool,
    strict: bool,
}

impl ZqGcTrace for DatabasePayload {
    fn trace(&self, _: &mut ZqGcTraceCtx) {}
}

// ── Worker thread ──

fn worker_thread(
    rx: Receiver<Job>,
    tx: Sender<JobResult>,
    path: String,
    flags: OpenFlags,
    safe_integers: bool,
) {
    let conn = match Connection::open_with_flags(&path, flags) {
        Ok(c) => c,
        Err(e) => {
            let _ = tx.send(JobResult::Error(sqlite_err_msg(&e)));
            return;
        }
    };
    if path != ":memory:" && !path.starts_with("file::memory:") {
        let _ = conn.execute_batch("PRAGMA journal_mode = WAL; PRAGMA busy_timeout = 5000;");
    }
    let mut state = WorkerState {
        conn,
        safe_integers,
        active_tx: None,
        pending_tranxs: VecDeque::new(),
        savepoint_counter: 0,
        active_query: None,
        next_query_id: 1u64,
        next_tx_id: 1u32,
    };
    loop {
        let job = match rx.recv() {
            Ok(j) => j,
            Err(_) => break,
        };
        let result = process_job(&mut state, job);
        if let JobResult::Closed = result {
            let _ = tx.send(result);
            break;
        }
        let _ = tx.send(result);
    }
}

fn process_job(state: &mut WorkerState, job: Job) -> JobResult {
    match job.kind {
        JobKind::Execute { sql, params } => execute_statement(state, &sql, &params, job.tnx_id),
        JobKind::QueryStart { sql, params, tx_id } => {
            handle_query_start(state, &sql, &params, tx_id)
        }
        JobKind::FetchNextRow { query_id } => handle_fetch_next_row(state, query_id),
        JobKind::QueryOne { sql, params } => handle_query_one(state, &sql, &params, job.tnx_id),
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
            Ok(()) => JobResult::Savepoint { name },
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
        JobKind::Close => JobResult::Closed,
    }
}

fn file_control_impl(conn: &Connection, cmd: i32, val: i64) -> JobResult {
    let mut v = val;
    let rc = unsafe {
        rusqlite::ffi::sqlite3_file_control(
            conn.handle(),
            b"main\0".as_ptr() as *const i8,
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
    tx_id: Option<u32>,
) -> JobResult {
    if state.active_tx != tx_id && tx_id.is_some() {
        if let Some(block) = state
            .pending_tranxs
            .iter_mut()
            .find(|b| b.id == tx_id.unwrap_or(0))
        {
            block.jobs.push_back(Job {
                kind: JobKind::Execute {
                    sql: sql.to_string(),
                    params: params.to_vec(),
                },
                tnx_id: tx_id,
            });
            return JobResult::Execute {
                changes: 0,
                last_insert_rowid: 0,
            };
        }
    }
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
    tx_id: Option<u32>,
) -> JobResult {
    // Check if query belongs to a pending transaction
    if state.active_tx != tx_id && tx_id.is_some() {
        if let Some(tnx) = state
            .pending_tranxs
            .iter_mut()
            .find(|b| b.id == tx_id.unwrap_or(0))
        {
            tnx.jobs.push_back(Job {
                kind: JobKind::QueryStart {
                    sql: sql.to_string(),
                    params: params.to_vec(),
                    tx_id,
                },
                tnx_id: tx_id,
            });
            let query_id = state.next_query_id;
            state.next_query_id += 1;
            return JobResult::QueryStart {
                query_id,
                column_names: vec![],
            };
        }
    }

    // Invalidate any previous query cursor
    state.active_query = None;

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
    let mut stmt_box: Box<rusqlite::Statement<'static>> = unsafe {
        Box::from_raw(Box::into_raw(Box::new(stmt)) as *mut rusqlite::Statement<'static>)
    };
    // Get a mutable reference to create rows
    let stmt_ref: &mut rusqlite::Statement<'static> = &mut *stmt_box;
    let stmt_ptr = stmt_ref as *mut rusqlite::Statement<'static>;

    let row_iter = match stmt_ref.query(refs.as_slice()) {
        Ok(r) => r,
        Err(e) => return JobResult::Error(sqlite_err_msg(&e)),
    };

    // Safety: row_iter borrows stmt_ref, but we store both in the same struct
    // and the struct is dropped atomically. The borrow is valid on the same thread.
    let rows_static: rusqlite::Rows<'static> = unsafe { std::mem::transmute(row_iter) };

    state.active_query = Some(ActiveQuery {
        query_id,
        stmt: stmt_box,
        stmt_ptr,
        rows: Some(rows_static),
        column_names: column_names.clone(),
    });

    JobResult::QueryStart {
        query_id,
        column_names,
    }
}

/// Fetch the next row from an active query cursor.
fn handle_fetch_next_row(state: &mut WorkerState, query_id: u64) -> JobResult {
    let query = match &mut state.active_query {
        Some(q) if q.query_id == query_id => q,
        Some(q) => {
            return JobResult::Error(format!(
                "query {} was cancelled (new query {} started)",
                query_id, q.query_id
            ))
        }
        None => return JobResult::Error("no active query".to_string()),
    };

    // Get the rows iterator (must exist if query is active)
    let rows = match query.rows.as_mut() {
        Some(r) => r,
        None => {
            // Iteration already complete
            state.active_query = None;
            return JobResult::QueryRow {
                query_id,
                row: None,
            };
        }
    };

    match rows.next() {
        Ok(Some(row)) => {
            let mut values = Vec::new();
            for i in 0..query.column_names.len() {
                if let Ok(val_ref) = row.get_ref(i) {
                    values.push(match val_ref {
                        rusqlite::types::ValueRef::Null => rusqlite::types::Value::Null,
                        rusqlite::types::ValueRef::Integer(i) => rusqlite::types::Value::Integer(i),
                        rusqlite::types::ValueRef::Real(r) => rusqlite::types::Value::Real(r),
                        rusqlite::types::ValueRef::Text(s) => {
                            rusqlite::types::Value::Text(String::from_utf8_lossy(s).into_owned())
                        }
                        rusqlite::types::ValueRef::Blob(b) => {
                            rusqlite::types::Value::Blob(b.to_vec())
                        }
                    });
                }
            }
            JobResult::QueryRow {
                query_id,
                row: Some(values),
            }
        }
        Ok(None) => {
            // Iteration complete, drop the cursor
            state.active_query = None;
            JobResult::QueryRow {
                query_id,
                row: None,
            }
        }
        Err(e) => {
            state.active_query = None;
            JobResult::Error(sqlite_err_msg(&e))
        }
    }
}

fn handle_query_one(
    state: &mut WorkerState,
    sql: &str,
    params: &[rusqlite::types::Value],
    tx_id: Option<u32>,
) -> JobResult {
    if state.active_tx != tx_id && tx_id.is_some() {
        if let Some(block) = state
            .pending_tranxs
            .iter_mut()
            .find(|b| b.id == tx_id.unwrap_or(0))
        {
            block.jobs.push_back(Job {
                kind: JobKind::QueryOne {
                    sql: sql.to_string(),
                    params: params.to_vec(),
                },
                tnx_id: tx_id,
            });
            return JobResult::QueryOne {
                row: None,
                column_names: vec![],
            };
        }
    }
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
        let mut values = Vec::new();
        for i in 0..column_names.len() {
            if let Ok(val_ref) = row.get_ref(i) {
                values.push(match val_ref {
                    rusqlite::types::ValueRef::Null => rusqlite::types::Value::Null,
                    rusqlite::types::ValueRef::Integer(i) => rusqlite::types::Value::Integer(i),
                    rusqlite::types::ValueRef::Real(r) => rusqlite::types::Value::Real(r),
                    rusqlite::types::ValueRef::Text(s) => {
                        rusqlite::types::Value::Text(String::from_utf8_lossy(s).into_owned())
                    }
                    rusqlite::types::ValueRef::Blob(b) => rusqlite::types::Value::Blob(b.to_vec()),
                });
            }
        }
        Ok(values)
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
        for job in tnx.jobs {
            let _ = process_job(state, job);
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
        Err(ctx.throw(
            ZqErrorType::Range,
            &format!(
                "expected {placeholders} bound parameter(s), got {}",
                params.len()
            ),
        ))
    } else {
        Ok(())
    }
}

// ── Zapi class definition ──

#[zq_class(name = "Database", payload = DatabasePayload, payload_no_gc)]
pub struct JSDatabase;

#[zq_class_impl]
#[allow(non_snake_case)]
impl JSDatabase {
    fn constructor<'a>(ctx: ZqCtx<'a>, cc: ZqCallInfo) -> Result<ZqValue<'a>, ZqError> {
        if cc.len() < 1 {
            ctx.throw(ZqErrorType::Type, "`path` is required");
            return Err(ZqError);
        }

        let path = cc.arg(0).as_string(ctx)?;
        let mut flags = OpenFlags::SQLITE_OPEN_READ_WRITE | OpenFlags::SQLITE_OPEN_CREATE;
        let mut safe_integers = false;
        let mut strict = false;
        if cc.len() > 1 {
            let opts = cc.arg(1);
            if !opts.is_undefined() {
                if let Ok(v) = opts.get_str(ctx, "readonly") {
                    if !v.is_undefined() && v.as_bool(ctx)? {
                        flags = OpenFlags::SQLITE_OPEN_READ_ONLY;
                    }
                }
                if let Ok(v) = opts.get_str(ctx, "readwrite") {
                    if !v.is_undefined() && v.as_bool(ctx)? {
                        flags = OpenFlags::SQLITE_OPEN_READ_WRITE;
                    }
                }
                if let Ok(v) = opts.get_str(ctx, "create") {
                    if !v.is_undefined() && !v.as_bool(ctx)? {
                        flags.remove(OpenFlags::SQLITE_OPEN_CREATE);
                    }
                }
                if let Ok(v) = opts.get_str(ctx, "safeIntegers") {
                    if !v.is_undefined() {
                        safe_integers = v.as_bool(ctx)?;
                    }
                }
                if let Ok(v) = opts.get_str(ctx, "strict") {
                    if !v.is_undefined() {
                        strict = v.as_bool(ctx)?;
                    }
                }
            }
        }
        let (worker_tx, job_rx) = bounded::<Job>(100);
        let (result_tx, worker_rx) = bounded::<JobResult>(100);
        let path_clone = path.clone();
        thread::spawn(move || {
            worker_thread(job_rx, result_tx, path_clone, flags, safe_integers);
        });
        let payload = DatabasePayload {
            worker_tx,
            worker_rx,
            safe_integers,
            strict,
        };

        JSDatabase::new_instance(ctx, payload)
    }

    #[zq_method]
    fn execute<'a>(ctx: ZqCtx<'a>, cc: ZqCallInfo) -> Result<ZqValue<'a>, ZqError> {
        let this = cc.this();
        let p = JSDatabase::payload(ctx, this).ok_or_else(|| {
            ctx.throw(ZqErrorType::Type, "not a Database");
            ZqError
        })?;
        if cc.len() < 1 {
            ctx.throw(ZqErrorType::Type, "`sql` is required");
            return Err(ZqError);
        }
        let sql = cc.arg(0).as_string(ctx)?;
        let params = js_args_to_sqlite(ctx, &cc, 1)?;
        check_strict(ctx, &sql, &params, p.strict)?;
        p.worker_tx
            .send(Job {
                kind: JobKind::Execute { sql, params },
                tnx_id: None,
            })
            .map_err(|_| {
                ctx.throw(ZqErrorType::Type, "worker closed");
                ZqError
            })?;

        // 异步：work 阻塞等待 worker 结果，convert 在 JS 线程构建返回值。
        let rx = p.worker_rx.clone();
        let safe_integers = p.safe_integers;
        ctx.spawn_promise(
            move || -> JobResult {
                rx.recv()
                    .unwrap_or_else(|_| JobResult::Error("worker closed".to_string()))
            },
            move |cx, result| match result {
                JobResult::Execute {
                    changes,
                    last_insert_rowid,
                } => build_changes(cx, changes, last_insert_rowid, safe_integers),
                JobResult::Error(e) => Err(throw_sqlite_error(cx, e)),
                _ => {
                    cx.throw(ZqErrorType::Type, "unexpected result type");
                    Err(ZqError)
                }
            },
        )
    }

    #[zq_method]
    fn query<'a>(ctx: ZqCtx<'a>, cc: ZqCallInfo) -> Result<ZqValue<'a>, ZqError> {
        let this = cc.this();
        let p = JSDatabase::payload(ctx, this).ok_or_else(|| {
            ctx.throw(ZqErrorType::Type, "not a Database");
            ZqError
        })?;
        if cc.len() < 1 {
            ctx.throw(ZqErrorType::Type, "`sql` is required");
            return Err(ZqError);
        }
        let sql = cc.arg(0).as_string(ctx)?;
        let params = js_args_to_sqlite(ctx, &cc, 1)?;
        check_strict(ctx, &sql, &params, p.strict)?;

        // Send QueryStart to worker
        p.worker_tx
            .send(Job {
                kind: JobKind::QueryStart {
                    sql,
                    params,
                    tx_id: None,
                },
                tnx_id: None,
            })
            .map_err(|e| ctx.throw(ZqErrorType::Type, &e.to_string()))?;

        let result = p
            .worker_rx
            .recv()
            .map_err(|e| ctx.throw(ZqErrorType::Type, &e.to_string()))?;

        let (query_id, column_names) = match result {
            JobResult::QueryStart {
                query_id,
                column_names,
            } => (query_id, column_names),
            JobResult::Error(e) => {
                return Err(ctx.throw(ZqErrorType::Type, &e));
            }
            _ => {
                return Err(ctx.throw(ZqErrorType::Type, "unexpected result type"));
            }
        };

        let safe_integers = p.safe_integers;
        let worker_tx = p.worker_tx.clone();
        let worker_rx = p.worker_rx.clone();

        ctx.new_async_iterator(SqlIter::new(
            query_id,
            worker_tx,
            worker_rx,
            column_names,
            safe_integers,
        ))
    }

    #[zq_method]
    fn queryOne<'a>(ctx: ZqCtx<'a>, cc: ZqCallInfo) -> Result<ZqValue<'a>, ZqError> {
        let this = cc.this();
        let p = JSDatabase::payload(ctx, this)
            .ok_or_else(|| ctx.throw(ZqErrorType::Type, "not a Database"))?;

        if cc.len() < 1 {
            return Err(ctx.throw(ZqErrorType::Type, "`sql` is required"));
        }

        let sql = cc.arg(0).as_string(ctx)?;
        let params = js_args_to_sqlite(ctx, &cc, 1)?;
        check_strict(ctx, &sql, &params, p.strict)?;
        p.worker_tx
            .send(Job {
                kind: JobKind::QueryOne { sql, params },
                tnx_id: None,
            })
            .map_err(|e| ctx.throw(ZqErrorType::Type, &e.to_string()))?;

        let rx = p.worker_rx.clone();
        let safe_integers = p.safe_integers;
        ctx.spawn_promise(
            move || -> JobResult {
                rx.recv()
                    .unwrap_or_else(|_| JobResult::Error("worker closed".to_string()))
            },
            move |cx, result| match result {
                JobResult::QueryOne { row, column_names } => match row {
                    Some(values) => {
                        let obj = cx.new_object()?;
                        for (i, val) in values.iter().enumerate() {
                            let col_name = column_names.get(i).map(|s| s.as_str()).unwrap_or("col");
                            obj.set_str(
                                cx,
                                col_name,
                                util::sqlite_value_to_js_value(cx, val, safe_integers)?,
                            )?;
                        }
                        Ok(obj)
                    }
                    None => Ok(ZqValue::null()),
                },
                JobResult::Error(e) => Err(throw_sqlite_error(cx, e)),
                _ => Err(cx.throw(ZqErrorType::Type, "unexpected result type")),
            },
        )
    }

    #[zq_method]
    fn begin<'a>(ctx: ZqCtx<'a>, cc: ZqCallInfo) -> Result<ZqValue<'a>, ZqError> {
        let this = cc.this();
        let p = JSDatabase::payload(ctx, this)
            .ok_or_else(|| ctx.throw(ZqErrorType::Type, "not a Database"))?;

        let kind = if cc.len() > 0 && !cc.arg(0).is_undefined() {
            Some(cc.arg(0).as_string(ctx)?)
        } else {
            None
        };
        p.worker_tx
            .send(Job {
                kind: JobKind::Begin { kind },
                tnx_id: None,
            })
            .map_err(|e| ctx.throw(ZqErrorType::Type, &e.to_string()))?;

        let result = p
            .worker_rx
            .recv()
            .map_err(|e| ctx.throw(ZqErrorType::Type, &e.to_string()))?;
        match result {
            JobResult::Begin { tx_id } => JSTransaction::new_instance(
                ctx,
                Transaction::new(
                    this.raw(),
                    tx_id,
                    p.worker_tx.clone(),
                    p.worker_rx.clone(),
                    p.safe_integers,
                ),
            ),
            JobResult::Error(e) => Err(throw_sqlite_error(ctx, e)),
            _ => Err(ctx.throw(ZqErrorType::Type, "unexpected result type")),
        }
    }

    #[zq_method(name = "serialize")]
    fn serialize_method<'a>(ctx: ZqCtx<'a>, cc: ZqCallInfo<'a>) -> Result<ZqValue<'a>, ZqError> {
        let this = cc.this();
        let p = JSDatabase::payload(ctx, this)
            .ok_or_else(|| ctx.throw(ZqErrorType::Type, "not a Database"))?;

        let name = if cc.len() > 0 && !cc.arg(0).is_undefined() {
            Some(cc.arg(0).as_string(ctx)?)
        } else {
            None
        };
        p.worker_tx
            .send(Job {
                kind: JobKind::Serialize { name },
                tnx_id: None,
            })
            .map_err(|e| ctx.throw(ZqErrorType::Type, &e.to_string()))?;

        let rx = p.worker_rx.clone();
        ctx.spawn_promise(
            move || -> JobResult {
                rx.recv()
                    .unwrap_or_else(|_| JobResult::Error("worker closed".to_string()))
            },
            move |cx, result| match result {
                JobResult::Serialize { data } => {
                    let arr = cx.new_array(&[])?;
                    for &byte in &data {
                        let _ = arr.array_push(cx, ZqValue::number(byte as f64));
                    }
                    let uint8_array = cx.get_global("Uint8Array")?;
                    cx.call_constructor(uint8_array, &[arr])
                }
                JobResult::Error(e) => Err(throw_sqlite_error(cx, e)),
                _ => Err(cx.throw(ZqErrorType::Type, "unexpected result type")),
            },
        )
    }

    #[zq_static_method(name = "deserialize")]
    fn deserialize<'a>(ctx: ZqCtx<'a>, cc: ZqCallInfo<'a>) -> Result<ZqValue<'a>, ZqError> {
        if cc.len() < 1 {
            return Err(ctx.throw(ZqErrorType::Type, "`buffer` is required"));
        }

        let buf = cc.arg(0);
        let bytes = util::uint8_array_to_bytes(ctx, buf)?;
        let safe_integers = false;

        let (worker_tx, job_rx) = bounded::<Job>(100);
        let (result_tx, worker_rx) = bounded::<JobResult>(100);
        thread::spawn(move || {
            let mut conn = match Connection::open_in_memory() {
                Ok(c) => c,
                Err(e) => {
                    let _ = result_tx.send(JobResult::Error(sqlite_err_msg(&e)));
                    return;
                }
            };
            let data_ptr = bytes.as_ptr();
            let data_len = bytes.len();
            let owned = unsafe {
                rusqlite::serialize::OwnedData::from_raw_nonnull(
                    std::ptr::NonNull::new_unchecked(data_ptr as *mut u8),
                    data_len,
                )
            };
            if let Err(e) = conn.deserialize("main", owned, false) {
                let _ = result_tx.send(JobResult::Error(sqlite_err_msg(&e)));
                return;
            }
            let mut state = WorkerState {
                conn,
                safe_integers,
                active_tx: None,
                pending_tranxs: VecDeque::new(),
                savepoint_counter: 0,
                active_query: None,
                next_query_id: 1u64,
                next_tx_id: 1u32,
            };
            loop {
                let job = match job_rx.recv() {
                    Ok(j) => j,
                    Err(_) => break,
                };
                let result = process_job(&mut state, job);
                if let JobResult::Closed = result {
                    let _ = result_tx.send(result);
                    break;
                }
                let _ = result_tx.send(result);
            }
        });
        let payload = DatabasePayload {
            worker_tx,
            worker_rx,
            safe_integers,
            strict: false,
        };
        JSDatabase::new_instance(ctx, payload)
    }

    #[zq_method(name = "loadExtension")]
    fn load_extension<'a>(ctx: ZqCtx<'a>, cc: ZqCallInfo<'a>) -> Result<ZqValue<'a>, ZqError> {
        let this = cc.this();
        let p = JSDatabase::payload(ctx, this)
            .ok_or_else(|| ctx.throw(ZqErrorType::Type, "not a Database"))?;

        if cc.len() < 1 {
            return Err(ctx.throw(ZqErrorType::Type, "`path` is required"));
        }

        let path = cc.arg(0).as_string(ctx)?;
        p.worker_tx
            .send(Job {
                kind: JobKind::LoadExtension { path },
                tnx_id: None,
            })
            .map_err(|e| ctx.throw(ZqErrorType::Type, &e.to_string()))?;

        let rx = p.worker_rx.clone();
        ctx.spawn_promise(
            move || -> JobResult {
                rx.recv()
                    .unwrap_or_else(|_| JobResult::Error("worker closed".to_string()))
            },
            move |cx, result| match result {
                JobResult::LoadExtension => Ok(ZqValue::undefined()),
                JobResult::Error(e) => Err(throw_sqlite_error(cx, e)),
                _ => Err(cx.throw(ZqErrorType::Type, "unexpected result type")),
            },
        )
    }

    #[zq_method(name = "fileControl")]
    fn file_control<'a>(ctx: ZqCtx<'a>, cc: ZqCallInfo<'a>) -> Result<ZqValue<'a>, ZqError> {
        let this = cc.this();
        let p = JSDatabase::payload(ctx, this)
            .ok_or_else(|| ctx.throw(ZqErrorType::Type, "not a Database"))?;

        if cc.len() < 1 {
            return Err(ctx.throw(ZqErrorType::Type, "`cmd` is required"));
        }

        let cmd = cc.arg(0).as_i32(ctx)?;
        let val = if cc.len() > 1 && !cc.arg(1).is_undefined() {
            cc.arg(1).as_f64(ctx)? as i64
        } else {
            0
        };
        p.worker_tx
            .send(Job {
                kind: JobKind::FileControl { cmd, val },
                tnx_id: None,
            })
            .map_err(|e| ctx.throw(ZqErrorType::Type, &e.to_string()))?;

        let rx = p.worker_rx.clone();
        ctx.spawn_promise(
            move || -> JobResult {
                rx.recv()
                    .unwrap_or_else(|_| JobResult::Error("worker closed".to_string()))
            },
            move |cx, result| match result {
                JobResult::FileControl => Ok(ZqValue::undefined()),
                JobResult::Error(e) => Err(throw_sqlite_error(cx, e)),
                _ => Err(cx.throw(ZqErrorType::Type, "unexpected result type")),
            },
        )
    }

    #[zq_method(name = "close")]
    fn close<'a>(ctx: ZqCtx<'a>, cc: ZqCallInfo<'a>) -> Result<ZqValue<'a>, ZqError> {
        let this = cc.this();
        let p = JSDatabase::payload(ctx, this)
            .ok_or_else(|| ctx.throw(ZqErrorType::Type, "not a Database"))?;

        let throw_on_error = if cc.len() > 0 {
            cc.arg(0).as_bool(ctx)?
        } else {
            false
        };

        if let Err(e) = p.worker_tx.send(Job {
            kind: JobKind::Close,
            tnx_id: None,
        }) {
            if throw_on_error {
                return Err(ctx.throw(ZqErrorType::Type, &e.to_string()));
            }
        }

        Ok(ZqValue::undefined())
    }
}
