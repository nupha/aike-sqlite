// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright (c) 2025-2026 John Ray <996351336@qq.com>

//! Transaction class (run/query on an open block, commit/rollback)

use std::{collections::VecDeque, sync::Arc};

use crossbeam_channel::{Receiver, Sender};
use zuqe_zapi::*;
use zuqe_zapi_macros::{zq_class, zq_class_impl, zq_method};

use crate::{
    database::{Job, JobKind, JobResult},
    util::{self, build_changes, js_args_to_sqlite, sqlite_error_to_zq},
};

pub struct TransactionInner {
    db_raw: u64,
    tx_id: u32,
    worker_tx: Sender<Job>,
    worker_rx: Receiver<JobResult>,
    safe_integers: bool,
}

pub struct Transaction {
    inner: Arc<TransactionInner>,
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
            inner: Arc::new(TransactionInner {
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

struct TxIterData {
    rows: VecDeque<Vec<rusqlite::types::Value>>,
    column_names: Vec<String>,
    safe_integers: bool,
}

impl ZqAsyncIterable for TxIterData {
    fn fetch<'a>(&'a mut self, ctx: ZqCtx<'a>) -> Result<Option<ZqValue<'a>>, ZqError> {
        match self.rows.pop_front() {
            Some(row) => {
                let obj = ctx.object();
                for (i, val) in row.iter().enumerate() {
                    let col_name = self
                        .column_names
                        .get(i)
                        .map(|s| s.as_str())
                        .unwrap_or("col");
                    obj.set(
                        ctx,
                        col_name,
                        util::sqlite_value_to_js(ctx, &val, self.safe_integers)?,
                    )?;
                }
                Ok(Some(obj))
            }
            None => Ok(None),
        }
    }
}

#[zq_class(name = "Transaction", payload = Transaction)]
pub struct JSTransaction;

#[zq_class_impl]
#[allow(non_snake_case)]
impl JSTransaction {
    fn constructor<'a>(_: ZqCtx<'a>, _cc: ZqCallInfo<'a>) -> Result<ZqValue<'a>, ZqError> {
        Err(ZqError::type_error(
            "use db.begin() to create a Transaction",
        ))
    }

    #[zq_method]
    fn execute<'a>(cx: ZqCtx<'a>, cc: ZqCallInfo<'a>) -> Result<ZqValue<'a>, ZqError> {
        let this = cc.this(cx);
        let p = JSTransaction::payload(cx, this)
            .ok_or_else(|| ZqError::type_error("not a Transaction"))?;

        if cc.len() < 1 {
            return Err(ZqError::type_error("`sql` is required"));
        }

        let sql = cc.arg(cx, 0).as_string(cx)?;
        let params = js_args_to_sqlite(cx, &cc, 1)?;

        let job = Job {
            id: 0,
            kind: JobKind::Execute { sql, params },
            tx_id: Some(p.inner.tx_id),
        };

        p.inner
            .worker_tx
            .send(job)
            .map_err(|_| ZqError::type_error("worker closed"))?;

        let rx = p.inner.worker_rx.clone();
        let safe_integers = p.inner.safe_integers;
        cx.spawn_promise(
            move || -> JobResult {
                rx.recv()
                    .unwrap_or_else(|_| JobResult::Error("worker closed".to_string()))
            },
            move |cx, result| match result {
                JobResult::Execute {
                    changes,
                    last_insert_rowid,
                } => build_changes(cx, changes, last_insert_rowid, safe_integers),
                JobResult::Error(e) => Err(sqlite_error_to_zq(e)),
                _ => Err(ZqError::type_error("unexpected result type")),
            },
        )
    }

    #[zq_method]
    fn query<'a>(cx: ZqCtx<'a>, cc: ZqCallInfo<'a>) -> Result<ZqValue<'a>, ZqError> {
        let this = cc.this(cx);
        let p = JSTransaction::payload(cx, this)
            .ok_or_else(|| ZqError::type_error("not a Transaction"))?;

        if cc.len() < 1 {
            return Err(ZqError::type_error("`sql` is required"));
        }

        let sql = cc.arg(cx, 0).as_string(cx)?;
        let params = js_args_to_sqlite(cx, &cc, 1)?;

        // 向 worker 发送 query job 并等待所有结果
        let job = Job {
            id: 0,
            kind: JobKind::Query {
                sql,
                params,
                offset: 0,
                limit: None,
            },
            tx_id: Some(p.inner.tx_id),
        };
        p.inner
            .worker_tx
            .send(job)
            .map_err(|_| ZqError::type_error("worker closed"))?;
        let result = p
            .inner
            .worker_rx
            .recv()
            .map_err(|_| ZqError::type_error("worker closed"))?;

        let (rows, column_names) = match result {
            JobResult::Query {
                rows, column_names, ..
            } => (rows, column_names),
            JobResult::Error(e) => return Err(ZqError::type_error(&e)),
            _ => return Err(ZqError::type_error("unexpected result type")),
        };

        let safe_integers = p.inner.safe_integers;

        cx.new_async_iterator(TxIterData {
            rows: rows.into(),
            column_names,
            safe_integers,
        })
        // tx_fetcher::new_async_iterator(
        //     cx,
        //     TxIterData {
        //         rows: rows.into(),
        //         column_names,
        //         safe_integers,
        //     },
        // )
    }

    #[zq_method]
    fn queryOne<'a>(cx: ZqCtx<'a>, cc: ZqCallInfo<'a>) -> Result<ZqValue<'a>, ZqError> {
        let this = cc.this(cx);
        let p = JSTransaction::payload(cx, this)
            .ok_or_else(|| ZqError::type_error("not a Transaction"))?;

        if cc.len() < 1 {
            return Err(ZqError::type_error("`sql` is required"));
        }

        let sql = cc.arg(cx, 0).as_string(cx)?;
        let params = js_args_to_sqlite(cx, &cc, 1)?;

        let job = Job {
            id: 0,
            kind: JobKind::QueryOne { sql, params },
            tx_id: Some(p.inner.tx_id),
        };

        p.inner
            .worker_tx
            .send(job)
            .map_err(|_| ZqError::type_error("worker closed"))?;

        let rx = p.inner.worker_rx.clone();
        let safe_integers = p.inner.safe_integers;
        cx.spawn_promise(
            move || -> JobResult {
                rx.recv()
                    .unwrap_or_else(|_| JobResult::Error("worker closed".to_string()))
            },
            move |cx, result| match result {
                JobResult::QueryOne { row, column_names } => match row {
                    Some(values) => {
                        let obj = cx.object();
                        for (i, val) in values.iter().enumerate() {
                            let col_name = column_names.get(i).map(|s| s.as_str()).unwrap_or("col");
                            obj.set(
                                cx,
                                col_name,
                                util::sqlite_value_to_js(cx, val, safe_integers)?,
                            )?;
                        }
                        Ok(obj)
                    }
                    None => Ok(cx.null()),
                },
                JobResult::Error(e) => Err(sqlite_error_to_zq(e)),
                _ => Err(ZqError::type_error("unexpected result type")),
            },
        )
    }

    #[zq_method]
    fn commit<'a>(cx: ZqCtx<'a>, _cc: ZqCallInfo<'a>) -> Result<ZqValue<'a>, ZqError> {
        let this = _cc.this(cx);
        let p = JSTransaction::payload(cx, this)
            .ok_or_else(|| ZqError::type_error("not a Transaction"))?;

        let job = Job {
            id: 0,
            kind: JobKind::Commit {
                tx_id: p.inner.tx_id,
            },
            tx_id: Some(p.inner.tx_id),
        };

        p.inner
            .worker_tx
            .send(job)
            .map_err(|_| ZqError::type_error("worker closed"))?;

        let rx = p.inner.worker_rx.clone();
        cx.spawn_promise(
            move || -> JobResult {
                rx.recv()
                    .unwrap_or_else(|_| JobResult::Error("worker closed".to_string()))
            },
            move |cx, result| match result {
                JobResult::Commit => Ok(cx.undefined()),
                JobResult::Error(e) => Err(sqlite_error_to_zq(e)),
                _ => Err(ZqError::type_error("unexpected result type")),
            },
        )
    }

    #[zq_method]
    fn rollback<'a>(cx: ZqCtx<'a>, _cc: ZqCallInfo<'a>) -> Result<ZqValue<'a>, ZqError> {
        let this = _cc.this(cx);
        let p = JSTransaction::payload(cx, this)
            .ok_or_else(|| ZqError::type_error("not a Transaction"))?;

        let job = Job {
            id: 0,
            kind: JobKind::Rollback {
                tx_id: p.inner.tx_id,
            },
            tx_id: Some(p.inner.tx_id),
        };

        p.inner
            .worker_tx
            .send(job)
            .map_err(|_| ZqError::type_error("worker closed"))?;

        let rx = p.inner.worker_rx.clone();
        cx.spawn_promise(
            move || -> JobResult {
                rx.recv()
                    .unwrap_or_else(|_| JobResult::Error("worker closed".to_string()))
            },
            move |cx, result| match result {
                JobResult::Rollback => Ok(cx.undefined()),
                JobResult::Error(e) => Err(sqlite_error_to_zq(e)),
                _ => Err(ZqError::type_error("unexpected result type")),
            },
        )
    }

    #[zq_method]
    fn savepoint<'a>(cx: ZqCtx<'a>, _cc: ZqCallInfo<'a>) -> Result<ZqValue<'a>, ZqError> {
        let this = _cc.this(cx);
        let p = JSTransaction::payload(cx, this)
            .ok_or_else(|| ZqError::type_error("not a Transaction"))?;

        let savepoint_name = format!("sp_{}", p.inner.tx_id);

        let job = Job {
            id: 0,
            kind: JobKind::Savepoint {
                name: savepoint_name.clone(),
            },
            tx_id: Some(p.inner.tx_id),
        };

        p.inner
            .worker_tx
            .send(job)
            .map_err(|_| ZqError::type_error("worker closed"))?;

        let _result = p
            .inner
            .worker_rx
            .recv()
            .map_err(|_| ZqError::type_error("worker closed"))?;

        JSSavepoint::new_instance(
            cx,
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
    fn constructor<'a>(_: ZqCtx<'a>, _cc: ZqCallInfo<'a>) -> Result<ZqValue<'a>, ZqError> {
        Err(ZqError::type_error(
            "use tx.savepoint() to create a Savepoint",
        ))
    }

    #[zq_method]
    fn rollback<'a>(cx: ZqCtx<'a>, _cc: ZqCallInfo<'a>) -> Result<ZqValue<'a>, ZqError> {
        let this = _cc.this(cx);
        let p =
            JSSavepoint::payload(cx, this).ok_or_else(|| ZqError::type_error("not a Savepoint"))?;

        let job = Job {
            id: 0,
            kind: JobKind::RollbackToSavepoint {
                name: p.inner.name.clone(),
            },
            tx_id: Some(p.inner.tx_id),
        };

        p.inner
            .worker_tx
            .send(job)
            .map_err(|_| ZqError::type_error("worker closed"))?;

        let rx = p.inner.worker_rx.clone();
        cx.spawn_promise(
            move || -> JobResult {
                rx.recv()
                    .unwrap_or_else(|_| JobResult::Error("worker closed".to_string()))
            },
            move |cx, result| match result {
                JobResult::RollbackToSavepoint => Ok(cx.undefined()),
                JobResult::Error(e) => Err(sqlite_error_to_zq(e)),
                _ => Err(ZqError::type_error("unexpected result type")),
            },
        )
    }

    #[zq_method]
    fn release<'a>(cx: ZqCtx<'a>, _cc: ZqCallInfo<'a>) -> Result<ZqValue<'a>, ZqError> {
        let this = _cc.this(cx);
        let p =
            JSSavepoint::payload(cx, this).ok_or_else(|| ZqError::type_error("not a Savepoint"))?;

        let job = Job {
            id: 0,
            kind: JobKind::ReleaseSavepoint {
                name: p.inner.name.clone(),
            },
            tx_id: Some(p.inner.tx_id),
        };

        p.inner
            .worker_tx
            .send(job)
            .map_err(|_| ZqError::type_error("worker closed"))?;

        let rx = p.inner.worker_rx.clone();
        cx.spawn_promise(
            move || -> JobResult {
                rx.recv()
                    .unwrap_or_else(|_| JobResult::Error("worker closed".to_string()))
            },
            move |cx, result| match result {
                JobResult::ReleaseSavepoint => Ok(cx.undefined()),
                JobResult::Error(e) => Err(sqlite_error_to_zq(e)),
                _ => Err(ZqError::type_error("unexpected result type")),
            },
        )
    }
}
