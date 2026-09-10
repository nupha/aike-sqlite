// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright (c) 2025-2026 John Ray <996351336@qq.com>

//! Transaction class (run/query on an open block, commit/rollback)

use std::sync::Arc;

use crossbeam_channel::{Receiver, Sender};
use zuqe_zapi::*;
use zuqe_zapi_macros::{zq_class, zq_class_impl, zq_method};

use crate::{
    database::{Job, JobKind, JobResult},
    iter::SqlIter,
    util::{self, build_changes, js_args_to_sqlite, throw_sqlite_error},
};

struct TnxInner {
    db_raw: u64,
    tx_id: u32,
    worker_tx: Sender<Job>,
    worker_rx: Receiver<JobResult>,
    safe_integers: bool,
}

pub struct Transaction {
    inner: Arc<TnxInner>,
}

impl Transaction {
    pub fn new(
        db_raw: u64,
        tx_id: u32,
        worker_tx: Sender<Job>,
        worker_rx: Receiver<JobResult>,
        safe_integers: bool,
    ) -> Self {
        Self {
            inner: Arc::new(TnxInner {
                db_raw,
                tx_id,
                worker_tx,
                worker_rx,
                safe_integers,
            }),
        }
    }
}

impl ZqGcTrace for Transaction {
    fn trace(&self, _ctx: &mut ZqGcTraceCtx) {}
}

#[zq_class(name = "Transaction", payload = Transaction)]
pub struct JSTransaction;

#[zq_class_impl]
#[allow(non_snake_case)]
impl JSTransaction {
    fn constructor<'a>(ctx: ZqCtx, _cc: ZqCallInfo) -> Result<ZqValue<'a>, ZqError> {
        Err(ctx.throw(ZqErrorType::Type, "use db.begin() to create a Transaction"))
    }

    #[zq_method]
    fn execute<'a>(ctx: ZqCtx<'a>, cc: ZqCallInfo) -> Result<ZqValue<'a>, ZqError> {
        let this = cc.this();
        let p = JSTransaction::payload(ctx, this)
            .ok_or_else(|| ctx.throw(ZqErrorType::Type, "not a Transaction"))?;

        if cc.len() < 1 {
            return Err(ctx.throw(ZqErrorType::Type, "`sql` is required"));
        }

        let sql = cc.arg(0).as_string(ctx)?;
        let params = js_args_to_sqlite(ctx, &cc, 1)?;

        let job = Job {
            kind: JobKind::Execute { sql, params },
            tnx_id: Some(p.inner.tx_id),
        };

        p.inner
            .worker_tx
            .send(job)
            .map_err(|e| ctx.throw(ZqErrorType::Type, &e.to_string()))?;

        let rx = p.inner.worker_rx.clone();
        let safe_integers = p.inner.safe_integers;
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
                _ => Err(cx.throw(ZqErrorType::Type, "unexpected result type")),
            },
        )
    }

    #[zq_method]
    fn query<'a>(ctx: ZqCtx<'a>, cc: ZqCallInfo) -> Result<ZqValue<'a>, ZqError> {
        let this = cc.this();
        let p = JSTransaction::payload(ctx, this)
            .ok_or_else(|| ctx.throw(ZqErrorType::Type, "not a Transaction"))?;

        if cc.len() < 1 {
            return Err(ctx.throw(ZqErrorType::Type, "`sql` is required"));
        }

        let sql = cc.arg(0).as_string(ctx)?;
        let params = js_args_to_sqlite(ctx, &cc, 1)?;

        // Send QueryStart to worker
        let job = Job {
            kind: JobKind::QueryStart {
                sql,
                params,
                tx_id: Some(p.inner.tx_id),
            },
            tnx_id: Some(p.inner.tx_id),
        };
        p.inner
            .worker_tx
            .send(job)
            .map_err(|e| ctx.throw(ZqErrorType::Type, &e.to_string()))?;
        let result = p
            .inner
            .worker_rx
            .recv()
            .map_err(|e| ctx.throw(ZqErrorType::Type, &e.to_string()))?;

        let (query_id, column_names) = match result {
            JobResult::QueryStart {
                query_id,
                column_names,
            } => (query_id, column_names),
            JobResult::Error(e) => return Err(ctx.throw(ZqErrorType::Type, &e)),
            _ => {
                return Err(ctx.throw(ZqErrorType::Type, "unexpected result type"));
            }
        };

        let safe_integers = p.inner.safe_integers;
        let worker_tx = p.inner.worker_tx.clone();
        let worker_rx = p.inner.worker_rx.clone();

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
        let p = JSTransaction::payload(ctx, this)
            .ok_or_else(|| ctx.throw(ZqErrorType::Type, "not a Transaction"))?;

        if cc.len() < 1 {
            return Err(ctx.throw(ZqErrorType::Type, "`sql` is required"));
        }

        let sql = cc.arg(0).as_string(ctx)?;
        let params = js_args_to_sqlite(ctx, &cc, 1)?;

        let job = Job {
            kind: JobKind::QueryOne { sql, params },
            tnx_id: Some(p.inner.tx_id),
        };

        p.inner
            .worker_tx
            .send(job)
            .map_err(|e| ctx.throw(ZqErrorType::Type, &e.to_string()))?;

        let rx = p.inner.worker_rx.clone();
        let safe_integers = p.inner.safe_integers;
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
    fn commit<'a>(ctx: ZqCtx<'a>, cc: ZqCallInfo) -> Result<ZqValue<'a>, ZqError> {
        let this = cc.this();
        let p = JSTransaction::payload(ctx, this)
            .ok_or_else(|| ctx.throw(ZqErrorType::Type, "not a Transaction"))?;

        let job = Job {
            kind: JobKind::Commit {
                tx_id: p.inner.tx_id,
            },
            tnx_id: Some(p.inner.tx_id),
        };

        p.inner
            .worker_tx
            .send(job)
            .map_err(|e| ctx.throw(ZqErrorType::Type, &e.to_string()))?;

        let rx = p.inner.worker_rx.clone();
        ctx.spawn_promise(
            move || -> JobResult {
                rx.recv()
                    .unwrap_or_else(|_| JobResult::Error("worker closed".to_string()))
            },
            move |cx, result| match result {
                JobResult::Commit => Ok(ZqValue::undefined()),
                JobResult::Error(e) => Err(throw_sqlite_error(cx, e)),
                _ => Err(cx.throw(ZqErrorType::Type, "unexpected result type")),
            },
        )
    }

    #[zq_method]
    fn rollback<'a>(ctx: ZqCtx<'a>, cc: ZqCallInfo) -> Result<ZqValue<'a>, ZqError> {
        let this = cc.this();
        let p = JSTransaction::payload(ctx, this)
            .ok_or_else(|| ctx.throw(ZqErrorType::Type, "not a Transaction"))?;

        let job = Job {
            kind: JobKind::Rollback {
                tx_id: p.inner.tx_id,
            },
            tnx_id: Some(p.inner.tx_id),
        };

        p.inner
            .worker_tx
            .send(job)
            .map_err(|e| ctx.throw(ZqErrorType::Type, &e.to_string()))?;

        let rx = p.inner.worker_rx.clone();
        ctx.spawn_promise(
            move || -> JobResult {
                rx.recv()
                    .unwrap_or_else(|_| JobResult::Error("worker closed".to_string()))
            },
            move |cx, result| match result {
                JobResult::Rollback => Ok(ZqValue::undefined()),
                JobResult::Error(e) => Err(throw_sqlite_error(cx, e)),
                _ => Err(cx.throw(ZqErrorType::Type, "unexpected result type")),
            },
        )
    }

    #[zq_method]
    fn savepoint<'a>(ctx: ZqCtx<'a>, cc: ZqCallInfo) -> Result<ZqValue<'a>, ZqError> {
        let this = cc.this();
        let p = JSTransaction::payload(ctx, this)
            .ok_or_else(|| ctx.throw(ZqErrorType::Type, "not a Transaction"))?;

        let savepoint_name = format!("sp_{}", p.inner.tx_id);

        let job = Job {
            kind: JobKind::Savepoint {
                name: savepoint_name.clone(),
            },
            tnx_id: Some(p.inner.tx_id),
        };

        p.inner
            .worker_tx
            .send(job)
            .map_err(|e| ctx.throw(ZqErrorType::Type, &e.to_string()))?;

        let _ = p
            .inner
            .worker_rx
            .recv()
            .map_err(|_| ctx.throw(ZqErrorType::Type, "worker closed"))?;

        JSSavepoint::new_instance(
            ctx,
            Savepoint::new(
                savepoint_name,
                p.inner.worker_tx.clone(),
                p.inner.worker_rx.clone(),
                p.inner.tx_id,
            ),
        )
    }
}

// ── Savepoint class ──

pub struct SavepointInner {
    name: String,
    worker_tx: Sender<Job>,
    worker_rx: Receiver<JobResult>,
    tx_id: u32,
}

pub struct Savepoint {
    inner: Arc<SavepointInner>,
}

impl Savepoint {
    pub fn new(
        name: String,
        worker_tx: Sender<Job>,
        worker_rx: Receiver<JobResult>,
        tx_id: u32,
    ) -> Self {
        Self {
            inner: Arc::new(SavepointInner {
                name,
                worker_tx,
                worker_rx,
                tx_id,
            }),
        }
    }
}

impl ZqGcTrace for Savepoint {
    fn trace(&self, _ctx: &mut ZqGcTraceCtx) {}
}

#[zq_class(name = "Savepoint", payload = Savepoint, payload_no_gc)]
pub struct JSSavepoint;

#[zq_class_impl]
#[allow(non_snake_case)]
impl JSSavepoint {
    fn constructor<'a>(ctx: ZqCtx<'a>, _: ZqCallInfo<'a>) -> Result<ZqValue<'a>, ZqError> {
        Err(ctx.throw(
            ZqErrorType::Type,
            "use tx.savepoint() to create a Savepoint",
        ))
    }

    #[zq_method]
    fn rollback<'a>(ctx: ZqCtx<'a>, cc: ZqCallInfo<'a>) -> Result<ZqValue<'a>, ZqError> {
        let this = cc.this();
        let p = JSSavepoint::payload(ctx, this)
            .ok_or_else(|| ctx.throw(ZqErrorType::Type, "not a Savepoint"))?;

        let job = Job {
            kind: JobKind::RollbackToSavepoint {
                name: p.inner.name.clone(),
            },
            tnx_id: Some(p.inner.tx_id),
        };

        p.inner
            .worker_tx
            .send(job)
            .map_err(|e| ctx.throw(ZqErrorType::Type, &e.to_string()))?;

        let rx = p.inner.worker_rx.clone();
        ctx.spawn_promise(
            move || -> JobResult {
                rx.recv()
                    .unwrap_or_else(|_| JobResult::Error("worker closed".to_string()))
            },
            move |cx, result| match result {
                JobResult::RollbackToSavepoint => Ok(ZqValue::undefined()),
                JobResult::Error(e) => Err(throw_sqlite_error(cx, e)),
                _ => Err(cx.throw(ZqErrorType::Type, "unexpected result type")),
            },
        )
    }

    #[zq_method]
    fn release<'a>(ctx: ZqCtx<'a>, cc: ZqCallInfo<'a>) -> Result<ZqValue<'a>, ZqError> {
        let this = cc.this();
        let p = JSSavepoint::payload(ctx, this)
            .ok_or_else(|| ctx.throw(ZqErrorType::Type, "not a Savepoint"))?;

        let job = Job {
            kind: JobKind::ReleaseSavepoint {
                name: p.inner.name.clone(),
            },
            tnx_id: Some(p.inner.tx_id),
        };

        p.inner
            .worker_tx
            .send(job)
            .map_err(|e| ctx.throw(ZqErrorType::Type, &e.to_string()))?;

        let rx = p.inner.worker_rx.clone();
        ctx.spawn_promise(
            move || -> JobResult {
                rx.recv()
                    .unwrap_or_else(|_| JobResult::Error("worker closed".to_string()))
            },
            move |cx, result| match result {
                JobResult::ReleaseSavepoint => Ok(ZqValue::undefined()),
                JobResult::Error(e) => Err(throw_sqlite_error(cx, e)),
                _ => Err(cx.throw(ZqErrorType::Type, "unexpected result type")),
            },
        )
    }
}
