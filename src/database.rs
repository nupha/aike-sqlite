//! Database class + per-DB worker (open, close, execute, query, queryOne, begin, serialize)

use std::collections::VecDeque;
use std::sync::atomic::{AtomicU64, Ordering};
use std::thread;

use crossbeam_channel::{bounded, Receiver, Sender};
use rusqlite::{Connection, OpenFlags};
use zuqe_zapi::*;
use zuqe_zapi::__private::zapi_singleton;
use zuqe_zapi::ffi::ZqRawValue;
use zuqe_zapi_macros::{zq_class, zq_class_impl, zq_method, zq_static_method};

use crate::tx::{Transaction, ZqTransaction};
use crate::util::{self, js_args_to_sqlite, build_changes};

// ── Job types for the worker ──

type JobId = u64;

#[derive(Debug, Clone)]
pub enum JobKind {
    Execute { sql: String, params: Vec<rusqlite::types::Value> },
    Query { sql: String, params: Vec<rusqlite::types::Value> },
    QueryOne { sql: String, params: Vec<rusqlite::types::Value> },
    Begin { kind: Option<String> },
    Commit { tx_id: u32 },
    Rollback { tx_id: u32 },
    Savepoint { name: String },
    ReleaseSavepoint { name: String },
    RollbackToSavepoint { name: String },
    Serialize { name: Option<String> },
    LoadExtension { path: String },
    Close,
}

#[derive(Debug)]
pub enum JobResult {
    Execute { changes: usize, last_insert_rowid: i64 },
    Query { rows: Vec<Vec<rusqlite::types::Value>>, column_names: Vec<String> },
    QueryOne { row: Option<Vec<rusqlite::types::Value>>, column_names: Vec<String> },
    Begin { tx_id: u32 },
    Commit, Rollback,
    Savepoint { name: String },
    ReleaseSavepoint, RollbackToSavepoint,
    Serialize { data: Vec<u8> },
    LoadExtension,
    Error(String), Closed,
}

#[derive(Debug, Clone)]
pub struct Job {
    pub id: JobId,
    pub kind: JobKind,
    pub tx_id: Option<u32>,
}

struct WorkerState {
    conn: Connection,
    safe_integers: bool,
    next_id: JobId,
    active_tx: Option<u32>,
    pending_txs: VecDeque<TxBlock>,
    savepoint_counter: u32,
}

struct TxBlock {
    id: u32,
    kind: Option<String>,
    jobs: VecDeque<Job>,
}

pub struct DatabasePayload {
    worker_tx: Sender<Job>,
    worker_rx: Receiver<JobResult>,
    next_id: AtomicU64,
    safe_integers: bool,
}

impl DatabasePayload {
    fn next_job_id(&self) -> JobId {
        self.next_id.fetch_add(1, Ordering::SeqCst)
    }
}

impl ZqGcTrace for DatabasePayload {
    fn trace(&self, _ctx: &mut ZqGcTraceCtx) {}
}

// ── Worker thread ──

fn worker_thread(rx: Receiver<Job>, tx: Sender<JobResult>, path: String, flags: OpenFlags, safe_integers: bool) {
    let conn = match Connection::open_with_flags(&path, flags) {
        Ok(c) => c,
        Err(e) => { let _ = tx.send(JobResult::Error(e.to_string())); return; }
    };
    if path != ":memory:" && !path.starts_with("file::memory:") {
        let _ = conn.execute_batch("PRAGMA journal_mode = WAL; PRAGMA busy_timeout = 5000;");
    }
    let mut state = WorkerState {
        conn, safe_integers, next_id: 1u64,
        active_tx: None, pending_txs: VecDeque::new(), savepoint_counter: 0,
    };
    loop {
        let job = match rx.recv() {
            Ok(j) => j,
            Err(_) => break,
        };
        let result = process_job(&mut state, job);
        if let JobResult::Closed = result { let _ = tx.send(result); break; }
        let _ = tx.send(result);
    }
}

fn process_job(state: &mut WorkerState, job: Job) -> JobResult {
    match job.kind {
        JobKind::Execute { sql, params } => execute_statement(state, &sql, &params, job.tx_id),
        JobKind::Query { sql, params } => execute_query(state, &sql, &params, job.tx_id),
        JobKind::QueryOne { sql, params } => execute_query_one(state, &sql, &params, job.tx_id),
        JobKind::Begin { kind } => {
            let kind_str = kind.unwrap_or_else(|| "deferred".to_string());
            let tx_id = state.next_id as u32;
            state.next_id += 1;
            if state.active_tx.is_none() {
                match state.conn.execute_batch(&format!("BEGIN {kind_str}")) {
                    Ok(()) => { state.active_tx = Some(tx_id); JobResult::Begin { tx_id } }
                    Err(e) => JobResult::Error(e.to_string()),
                }
            } else {
                state.pending_txs.push_back(TxBlock { id: tx_id, kind: Some(kind_str), jobs: VecDeque::new() });
                JobResult::Begin { tx_id }
            }
        }
        JobKind::Commit { tx_id } => {
            if state.active_tx == Some(tx_id) {
                match state.conn.execute_batch("COMMIT") {
                    Ok(()) => { state.active_tx = None; promote_pending(state); JobResult::Commit }
                    Err(e) => JobResult::Error(e.to_string()),
                }
            } else { JobResult::Error("transaction not active".to_string()) }
        }
        JobKind::Rollback { tx_id } => {
            if state.active_tx == Some(tx_id) {
                match state.conn.execute_batch("ROLLBACK") {
                    Ok(()) => { state.active_tx = None; promote_pending(state); JobResult::Rollback }
                    Err(e) => JobResult::Error(e.to_string()),
                }
            } else { JobResult::Error("transaction not active".to_string()) }
        }
        JobKind::Savepoint { name } => match state.conn.execute_batch(&format!("SAVEPOINT {name}")) {
            Ok(()) => JobResult::Savepoint { name }, Err(e) => JobResult::Error(e.to_string()),
        },
        JobKind::ReleaseSavepoint { name } => match state.conn.execute_batch(&format!("RELEASE {name}")) {
            Ok(()) => JobResult::ReleaseSavepoint, Err(e) => JobResult::Error(e.to_string()),
        },
        JobKind::RollbackToSavepoint { name } => match state.conn.execute_batch(&format!("ROLLBACK TO {name}")) {
            Ok(()) => JobResult::RollbackToSavepoint, Err(e) => JobResult::Error(e.to_string()),
        },
        JobKind::Serialize { name } => match serialize_database(&state.conn, name.as_deref()) {
            Ok(data) => JobResult::Serialize { data }, Err(e) => JobResult::Error(e.to_string()),
        },
        JobKind::LoadExtension { path } => {
            match unsafe { state.conn.load_extension(&path, Option::<&str>::None) } {
                Ok(()) => JobResult::LoadExtension, Err(e) => JobResult::Error(e.to_string()),
            }
        }
        JobKind::Close => JobResult::Closed,
    }
}

fn to_sql_params(params: &[rusqlite::types::Value]) -> Vec<Box<dyn rusqlite::types::ToSql>> {
    params.iter().map(|p| -> Box<dyn rusqlite::types::ToSql> {
        match p {
            rusqlite::types::Value::Null => Box::new(rusqlite::types::Value::Null),
            rusqlite::types::Value::Integer(i) => Box::new(*i),
            rusqlite::types::Value::Real(r) => Box::new(*r),
            rusqlite::types::Value::Text(s) => Box::new(s.clone()),
            rusqlite::types::Value::Blob(b) => Box::new(b.clone()),
        }
    }).collect()
}

fn to_refs(params: &[Box<dyn rusqlite::types::ToSql>]) -> Vec<&dyn rusqlite::types::ToSql> {
    params.iter().map(|p| p.as_ref()).collect()
}

fn execute_statement(state: &mut WorkerState, sql: &str, params: &[rusqlite::types::Value], tx_id: Option<u32>) -> JobResult {
    if state.active_tx != tx_id && tx_id.is_some() {
        if let Some(block) = state.pending_txs.iter_mut().find(|b| b.id == tx_id.unwrap_or(0)) {
            block.jobs.push_back(Job { id: 0, kind: JobKind::Execute { sql: sql.to_string(), params: params.to_vec() }, tx_id });
            return JobResult::Execute { changes: 0, last_insert_rowid: 0 };
        }
    }
    let mut stmt = match state.conn.prepare(sql) { Ok(s) => s, Err(e) => return JobResult::Error(e.to_string()) };
    let p = to_sql_params(params);
    let refs = to_refs(&p);
    match stmt.execute(refs.as_slice()) {
        Ok(changes) => JobResult::Execute { changes, last_insert_rowid: state.conn.last_insert_rowid() },
        Err(e) => JobResult::Error(e.to_string()),
    }
}

fn execute_query(state: &mut WorkerState, sql: &str, params: &[rusqlite::types::Value], tx_id: Option<u32>) -> JobResult {
    if state.active_tx != tx_id && tx_id.is_some() {
        if let Some(block) = state.pending_txs.iter_mut().find(|b| b.id == tx_id.unwrap_or(0)) {
            block.jobs.push_back(Job { id: 0, kind: JobKind::Query { sql: sql.to_string(), params: params.to_vec() }, tx_id });
            return JobResult::Query { rows: vec![], column_names: vec![] };
        }
    }
    let mut stmt = match state.conn.prepare(sql) { Ok(s) => s, Err(e) => return JobResult::Error(e.to_string()) };
    let column_names: Vec<String> = (0..stmt.column_count()).filter_map(|i| stmt.column_name(i).ok().map(|s| s.to_string())).collect();
    let p = to_sql_params(params);
    let refs = to_refs(&p);
    let mut rows = Vec::new();
    let mut row_iter = match stmt.query(refs.as_slice()) { Ok(r) => r, Err(e) => return JobResult::Error(e.to_string()) };
    while let Ok(Some(row)) = row_iter.next() {
        let mut values = Vec::new();
        for i in 0..column_names.len() {
            if let Ok(val_ref) = row.get_ref(i) {
                values.push(match val_ref {
                    rusqlite::types::ValueRef::Null => rusqlite::types::Value::Null,
                    rusqlite::types::ValueRef::Integer(i) => rusqlite::types::Value::Integer(i),
                    rusqlite::types::ValueRef::Real(r) => rusqlite::types::Value::Real(r),
                    rusqlite::types::ValueRef::Text(s) => rusqlite::types::Value::Text(String::from_utf8_lossy(s).into_owned()),
                    rusqlite::types::ValueRef::Blob(b) => rusqlite::types::Value::Blob(b.to_vec()),
                });
            }
        }
        rows.push(values);
    }
    JobResult::Query { rows, column_names }
}

fn execute_query_one(state: &mut WorkerState, sql: &str, params: &[rusqlite::types::Value], tx_id: Option<u32>) -> JobResult {
    if state.active_tx != tx_id && tx_id.is_some() {
        if let Some(block) = state.pending_txs.iter_mut().find(|b| b.id == tx_id.unwrap_or(0)) {
            block.jobs.push_back(Job { id: 0, kind: JobKind::QueryOne { sql: sql.to_string(), params: params.to_vec() }, tx_id });
            return JobResult::QueryOne { row: None, column_names: vec![] };
        }
    }
    let mut stmt = match state.conn.prepare(sql) { Ok(s) => s, Err(e) => return JobResult::Error(e.to_string()) };
    let column_names: Vec<String> = (0..stmt.column_count()).filter_map(|i| stmt.column_name(i).ok().map(|s| s.to_string())).collect();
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
                    rusqlite::types::ValueRef::Text(s) => rusqlite::types::Value::Text(String::from_utf8_lossy(s).into_owned()),
                    rusqlite::types::ValueRef::Blob(b) => rusqlite::types::Value::Blob(b.to_vec()),
                });
            }
        }
        Ok(values)
    });
    match row_result {
        Ok(row) => JobResult::QueryOne { row: Some(row), column_names },
        Err(rusqlite::Error::QueryReturnedNoRows) => JobResult::QueryOne { row: None, column_names },
        Err(e) => JobResult::Error(e.to_string()),
    }
}

fn promote_pending(state: &mut WorkerState) {
    if let Some(block) = state.pending_txs.pop_front() {
        let kind_str = block.kind.unwrap_or_else(|| "deferred".to_string());
        let _ = state.conn.execute_batch(&format!("BEGIN {kind_str}"));
        state.active_tx = Some(block.id);
        for job in block.jobs { let _ = process_job(state, job); }
    }
}

fn serialize_database(conn: &Connection, name: Option<&str>) -> Result<Vec<u8>, rusqlite::Error> {
    let data = conn.serialize(name.unwrap_or("main"))?;
    Ok(data.to_vec())
}

// ── Zapi class definition ──

#[zq_class(name = "Database", payload = DatabasePayload, payload_no_gc)]
pub struct ZqDatabase;

#[zq_class_impl]
#[allow(non_snake_case)]
impl ZqDatabase {
    fn constructor<'a>(cx: ZqCtx<'a>, cc: ZqCallInfo<'a>) -> Result<ZqValue<'a>, ZqError> {
        if cc.len() < 1 { return Err(ZqError::type_error("`path` is required")); }
        let path = cc.arg(&cx, 0).as_string(&cx)?;
        let mut flags = OpenFlags::SQLITE_OPEN_READ_WRITE | OpenFlags::SQLITE_OPEN_CREATE;
        let mut safe_integers = false;
        if cc.len() > 1 {
            let opts = cc.arg(&cx, 1);
            if !opts.is_undefined() {
                if let Ok(v) = opts.get(&cx, "readonly") { if !v.is_undefined() && v.as_bool(&cx)? { flags = OpenFlags::SQLITE_OPEN_READ_ONLY; } }
                if let Ok(v) = opts.get(&cx, "readwrite") { if !v.is_undefined() && v.as_bool(&cx)? { flags = OpenFlags::SQLITE_OPEN_READ_WRITE; } }
                if let Ok(v) = opts.get(&cx, "create") { if !v.is_undefined() && !v.as_bool(&cx)? { flags.remove(OpenFlags::SQLITE_OPEN_CREATE); } }
                if let Ok(v) = opts.get(&cx, "safeIntegers") { if !v.is_undefined() { safe_integers = v.as_bool(&cx)?; } }
            }
        }
        let (worker_tx, job_rx) = bounded::<Job>(100);
        let (result_tx, worker_rx) = bounded::<JobResult>(100);
        let path_clone = path.clone();
        thread::spawn(move || { worker_thread(job_rx, result_tx, path_clone, flags, safe_integers); });
        let payload = DatabasePayload { worker_tx, worker_rx, next_id: AtomicU64::new(1), safe_integers };
        ZqDatabase::new_instance(&cx, payload)
    }

    #[zq_method]
    fn execute<'a>(cx: ZqCtx<'a>, cc: ZqCallInfo<'a>) -> Result<ZqValue<'a>, ZqError> {
        let this = cc.this(&cx);
        let p = ZqDatabase::payload(&cx, this).ok_or_else(|| ZqError::type_error("not a Database"))?;
        if cc.len() < 1 { return Err(ZqError::type_error("`sql` is required")); }
        let sql = cc.arg(&cx, 0).as_string(&cx)?;
        let params = js_args_to_sqlite(&cx, &cc, 1)?;
        let job_id = p.next_job_id();
        p.worker_tx.send(Job { id: job_id, kind: JobKind::Execute { sql, params }, tx_id: None })
            .map_err(|_| ZqError::type_error("worker closed"))?;
        // 异步：work 阻塞等待 worker 结果，convert 在 JS 线程构建返回值。
        let rx = p.worker_rx.clone();
        let safe_integers = p.safe_integers;
        cx.spawn_promise(
            move || -> JobResult { rx.recv().unwrap_or_else(|_| JobResult::Error("worker closed".to_string())) },
            move |cx, result| match result {
                JobResult::Execute { changes, last_insert_rowid } => build_changes(cx, changes, last_insert_rowid, safe_integers),
                JobResult::Error(e) => Err(ZqError::type_error(&e)),
                _ => Err(ZqError::type_error("unexpected result type")),
            }
        )
    }

    #[zq_method]
    fn query<'a>(cx: ZqCtx<'a>, cc: ZqCallInfo<'a>) -> Result<ZqValue<'a>, ZqError> {
        let this = cc.this(&cx);
        let p = ZqDatabase::payload(&cx, this).ok_or_else(|| ZqError::type_error("not a Database"))?;
        if cc.len() < 1 { return Err(ZqError::type_error("`sql` is required")); }
        let sql = cc.arg(&cx, 0).as_string(&cx)?;
        let params = js_args_to_sqlite(&cx, &cc, 1)?;
        let job_id = p.next_job_id();
        p.worker_tx.send(Job { id: job_id, kind: JobKind::Query { sql, params }, tx_id: None })
            .map_err(|_| ZqError::type_error("worker closed"))?;
        let rx = p.worker_rx.clone();
        let safe_integers = p.safe_integers;
        cx.spawn_promise(
            move || -> JobResult { rx.recv().unwrap_or_else(|_| JobResult::Error("worker closed".to_string())) },
            move |cx, result| match result {
                JobResult::Query { rows, column_names } => {
                    let arr = cx.array(&[]);
                    for row in rows {
                        let obj = cx.object();
                        for (i, val) in row.iter().enumerate() {
                            let col_name = column_names.get(i).map(|s| s.as_str()).unwrap_or("col");
                            obj.set(cx, col_name, util::sqlite_value_to_js(cx, val, safe_integers)?)?;
                        }
                        let _ = arr.array_push(cx, obj);
                    }
                    Ok(arr)
                }
                JobResult::Error(e) => Err(ZqError::type_error(&e)),
                _ => Err(ZqError::type_error("unexpected result type")),
            }
        )
    }

    #[zq_method]
    fn queryOne<'a>(cx: ZqCtx<'a>, cc: ZqCallInfo<'a>) -> Result<ZqValue<'a>, ZqError> {
        let this = cc.this(&cx);
        let p = ZqDatabase::payload(&cx, this).ok_or_else(|| ZqError::type_error("not a Database"))?;
        if cc.len() < 1 { return Err(ZqError::type_error("`sql` is required")); }
        let sql = cc.arg(&cx, 0).as_string(&cx)?;
        let params = js_args_to_sqlite(&cx, &cc, 1)?;
        let job_id = p.next_job_id();
        p.worker_tx.send(Job { id: job_id, kind: JobKind::QueryOne { sql, params }, tx_id: None })
            .map_err(|_| ZqError::type_error("worker closed"))?;
        let rx = p.worker_rx.clone();
        let safe_integers = p.safe_integers;
        cx.spawn_promise(
            move || -> JobResult { rx.recv().unwrap_or_else(|_| JobResult::Error("worker closed".to_string())) },
            move |cx, result| match result {
                JobResult::QueryOne { row, column_names } => match row {
                    Some(values) => {
                        let obj = cx.object();
                        for (i, val) in values.iter().enumerate() {
                            let col_name = column_names.get(i).map(|s| s.as_str()).unwrap_or("col");
                            obj.set(cx, col_name, util::sqlite_value_to_js(cx, val, safe_integers)?)?;
                        }
                        Ok(obj)
                    }
                    None => Ok(cx.null()),
                },
                JobResult::Error(e) => Err(ZqError::type_error(&e)),
                _ => Err(ZqError::type_error("unexpected result type")),
            }
        )
    }

    #[zq_method]
    fn begin<'a>(cx: ZqCtx<'a>, cc: ZqCallInfo<'a>) -> Result<ZqValue<'a>, ZqError> {
        let this = cc.this(&cx);
        let p = ZqDatabase::payload(&cx, this).ok_or_else(|| ZqError::type_error("not a Database"))?;
        let kind = if cc.len() > 0 && !cc.arg(&cx, 0).is_undefined() { Some(cc.arg(&cx, 0).as_string(&cx)?) } else { None };
        let job_id = p.next_job_id();
        p.worker_tx.send(Job { id: job_id, kind: JobKind::Begin { kind }, tx_id: None })
            .map_err(|_| ZqError::type_error("worker closed"))?;
        let result = p.worker_rx.recv().map_err(|_| ZqError::type_error("worker closed"))?;
        match result {
            JobResult::Begin { tx_id } => {
                ZqTransaction::new_instance(&cx, Transaction::new(this.raw(), tx_id, p.worker_tx.clone(), p.worker_rx.clone(), p.safe_integers))
            }
            JobResult::Error(e) => Err(ZqError::type_error(&e)),
            _ => Err(ZqError::type_error("unexpected result type")),
        }
    }

    #[zq_method(name = "serialize")]
    fn serialize_method<'a>(cx: ZqCtx<'a>, cc: ZqCallInfo<'a>) -> Result<ZqValue<'a>, ZqError> {
        let this = cc.this(&cx);
        let p = ZqDatabase::payload(&cx, this).ok_or_else(|| ZqError::type_error("not a Database"))?;
        let name = if cc.len() > 0 && !cc.arg(&cx, 0).is_undefined() { Some(cc.arg(&cx, 0).as_string(&cx)?) } else { None };
        let job_id = p.next_job_id();
        p.worker_tx.send(Job { id: job_id, kind: JobKind::Serialize { name }, tx_id: None })
            .map_err(|_| ZqError::type_error("worker closed"))?;
        let rx = p.worker_rx.clone();
        cx.spawn_promise(
            move || -> JobResult { rx.recv().unwrap_or_else(|_| JobResult::Error("worker closed".to_string())) },
            move |cx, result| match result {
                JobResult::Serialize { data } => {
                    let arr = cx.array(&[]);
                    for &byte in &data { let _ = arr.array_push(cx, cx.number(byte as f64)); }
                    let uint8_array = cx.get_global("Uint8Array")?;
                    cx.call_constructor(uint8_array, &[arr])
                }
                JobResult::Error(e) => Err(ZqError::type_error(&e)),
                _ => Err(ZqError::type_error("unexpected result type")),
            }
        )
    }

    #[zq_static_method(name = "deserialize")]
    fn deserialize<'a>(cx: ZqCtx<'a>, cc: ZqCallInfo<'a>) -> Result<ZqValue<'a>, ZqError> {
        if cc.len() < 1 { return Err(ZqError::type_error("`buffer` is required")); }
        let buf = cc.arg(&cx, 0);
        let bytes = util::uint8_array_to_bytes(&cx, buf)?;
        let flags = OpenFlags::SQLITE_OPEN_READ_WRITE | OpenFlags::SQLITE_OPEN_CREATE;
        let safe_integers = false;
        let (worker_tx, job_rx) = bounded::<Job>(100);
        let (result_tx, worker_rx) = bounded::<JobResult>(100);
        thread::spawn(move || {
            let mut conn = match Connection::open_in_memory() { Ok(c) => c, Err(e) => { let _ = result_tx.send(JobResult::Error(e.to_string())); return; } };
            let data_ptr = bytes.as_ptr();
            let data_len = bytes.len();
            let owned = unsafe { rusqlite::serialize::OwnedData::from_raw_nonnull(std::ptr::NonNull::new_unchecked(data_ptr as *mut u8), data_len) };
            if let Err(e) = conn.deserialize("main", owned, false) { let _ = result_tx.send(JobResult::Error(e.to_string())); return; }
            let mut state = WorkerState { conn, safe_integers, next_id: 1u64, active_tx: None, pending_txs: VecDeque::new(), savepoint_counter: 0 };
            loop {
                let job = match job_rx.recv() { Ok(j) => j, Err(_) => break };
                let result = process_job(&mut state, job);
                if let JobResult::Closed = result { let _ = result_tx.send(result); break; }
                let _ = result_tx.send(result);
            }
        });
        let payload = DatabasePayload { worker_tx, worker_rx, next_id: AtomicU64::new(1), safe_integers };
        ZqDatabase::new_instance(&cx, payload)
    }

    #[zq_method(name = "loadExtension")]
    fn load_extension<'a>(cx: ZqCtx<'a>, cc: ZqCallInfo<'a>) -> Result<ZqValue<'a>, ZqError> {
        let this = cc.this(&cx);
        let p = ZqDatabase::payload(&cx, this).ok_or_else(|| ZqError::type_error("not a Database"))?;
        if cc.len() < 1 { return Err(ZqError::type_error("`path` is required")); }
        let path = cc.arg(&cx, 0).as_string(&cx)?;
        let job_id = p.next_job_id();
        p.worker_tx.send(Job { id: job_id, kind: JobKind::LoadExtension { path }, tx_id: None })
            .map_err(|_| ZqError::type_error("worker closed"))?;
        let rx = p.worker_rx.clone();
        cx.spawn_promise(
            move || -> JobResult { rx.recv().unwrap_or_else(|_| JobResult::Error("worker closed".to_string())) },
            move |cx, result| match result {
                JobResult::LoadExtension => Ok(cx.undefined()),
                JobResult::Error(e) => Err(ZqError::type_error(&e)),
                _ => Err(ZqError::type_error("unexpected result type")),
            }
        )
    }

    #[zq_method(name = "close")]
    fn close<'a>(cx: ZqCtx<'a>, cc: ZqCallInfo<'a>) -> Result<ZqValue<'a>, ZqError> {
        let this = cc.this(&cx);
        let p = ZqDatabase::payload(&cx, this).ok_or_else(|| ZqError::type_error("not a Database"))?;
        let throw_on_error = if cc.len() > 0 { cc.arg(&cx, 0).as_bool(&cx)? } else { false };
        let job_id = p.next_job_id();
        if p.worker_tx.send(Job { id: job_id, kind: JobKind::Close, tx_id: None }).is_err() {
            if throw_on_error { return Err(ZqError::type_error("worker already closed")); }
        }
        Ok(cx.undefined())
    }
}
