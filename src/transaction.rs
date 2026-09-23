// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright (c) 2025-2026 John Ray <996351336@qq.com>

//! Transaction class (run/query on an open block, commit/rollback)

use std::sync::Arc;

use zuqe_zapi::*;
use zuqe_zapi_macros::{zq_class, zq_class_impl, zq_method};

use crate::{
    database::{Job, JobKind, JobResult},
    iter::SqlIter,
    util::{self, build_changes, js_args_to_sqlite, throw_sqlite_error},
    worker::Worker,
};

struct TnxInner {
    db_raw: u64,
    tx_id: u32,
    worker: Worker,
    safe_integers: bool,
}

pub struct Transaction {
    inner: Arc<TnxInner>,
    /// Set synchronously on commit()/rollback(); every further method throws.
    closed: bool,
}

impl Transaction {
    pub fn new(db_raw: u64, tx_id: u32, worker: Worker, safe_integers: bool) -> Self {
        Self {
            inner: Arc::new(TnxInner {
                db_raw,
                tx_id,
                worker,
                safe_integers,
            }),
            closed: false,
        }
    }
}

impl ZqGcTrace for Transaction {
    fn trace(&self, _ctx: &mut ZqGcTraceCtx) {}
}

/// Fetch the `this` payload and reject methods called on a closed transaction.
fn get_trnx_payload<'a>(ctx: ZqCtx<'a>, this: &ZqValue<'a>) -> Result<&'a Transaction, ZqError> {
    let p =
        JSTransaction::payload(ctx, *this).ok_or_else(|| ctx.throw_type("not a Transaction"))?;
    if p.closed {
        return Err(ctx.throw_type("transaction is closed"));
    }
    Ok(p)
}

/// Mutable variant so commit()/rollback() can close the transaction.
fn get_trnx_payload_mut<'a>(
    ctx: ZqCtx<'a>,
    this: &ZqValue<'a>,
) -> Result<&'a mut Transaction, ZqError> {
    let p = JSTransaction::payload_mut(ctx, *this)
        .ok_or_else(|| ctx.throw_type("not a Transaction"))?;
    if p.closed {
        return Err(ctx.throw_type("transaction is closed"));
    }
    Ok(p)
}

#[zq_class(name = "Transaction", payload = Transaction)]
pub struct JSTransaction;

#[zq_class_impl]
#[allow(non_snake_case)]
impl JSTransaction {
    fn constructor<'a>(ctx: ZqCtx, _cc: ZqCallInfo) -> Result<ZqValue<'a>, ZqError> {
        Err(ctx.throw_type("use db.begin() to create a Transaction"))
    }

    #[zq_method]
    fn execute<'a>(ctx: ZqCtx<'a>, cc: ZqCallInfo<'a>) -> Result<ZqValue<'a>, ZqError> {
        let p = get_trnx_payload(ctx, &cc.this())?;

        if cc.len() < 1 {
            return Err(ctx.throw_type("`sql` is required"));
        }

        let sql = cc.arg(0).to_utf8_string(ctx)?;
        let params = js_args_to_sqlite(ctx, &cc, 1)?;

        let job = Job::new(JobKind::Execute { sql, params }, Some(p.inner.tx_id));

        let safe_integers = p.inner.safe_integers;
        p.inner
            .worker
            .promise(ctx, job, move |cx, result| match result {
                JobResult::Execute {
                    changes,
                    last_insert_rowid,
                } => build_changes(cx, changes, last_insert_rowid, safe_integers),
                JobResult::Error(e) => Err(throw_sqlite_error(cx, e)),
                _ => Err(cx.throw_type("unexpected result type")),
            })
    }

    #[zq_method]
    fn query<'a>(ctx: ZqCtx<'a>, cc: ZqCallInfo<'a>) -> Result<ZqValue<'a>, ZqError> {
        let p = get_trnx_payload(ctx, &cc.this())?;

        if cc.len() < 1 {
            return Err(ctx.throw_type("`sql` is required"));
        }

        let sql = cc.arg(0).to_utf8_string(ctx)?;
        let params = js_args_to_sqlite(ctx, &cc, 1)?;

        let job = Job::new(
            JobKind::QueryStart {
                sql,
                params,
                tx_id: Some(p.inner.tx_id),
            },
            Some(p.inner.tx_id),
        );
        let result = p.inner.worker.call(ctx, job)?;

        let (query_id, column_names) = match result {
            JobResult::QueryStart {
                query_id,
                column_names,
            } => (query_id, column_names),
            JobResult::Error(e) => return Err(ctx.throw_type(&e)),
            _ => {
                return Err(ctx.throw_type("unexpected result type"));
            }
        };

        let safe_integers = p.inner.safe_integers;
        ctx.new_async_iterator(SqlIter::new(
            query_id,
            p.inner.worker.clone(),
            column_names,
            safe_integers,
        ))
    }

    #[zq_method]
    fn queryOne<'a>(ctx: ZqCtx<'a>, cc: ZqCallInfo<'a>) -> Result<ZqValue<'a>, ZqError> {
        let p = get_trnx_payload(ctx, &cc.this())?;

        if cc.len() < 1 {
            return Err(ctx.throw_type("`sql` is required"));
        }

        let sql = cc.arg(0).to_utf8_string(ctx)?;
        let params = js_args_to_sqlite(ctx, &cc, 1)?;

        let job = Job::new(JobKind::QueryOne { sql, params }, Some(p.inner.tx_id));

        let safe_integers = p.inner.safe_integers;
        p.inner
            .worker
            .promise(ctx, job, move |cx, result| match result {
                JobResult::QueryOne { row, column_names } => match row {
                    Some(values) => {
                        let obj = ZqValue::new_object(cx)?;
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
                _ => Err(cx.throw_type("unexpected result type")),
            })
    }

    #[zq_method]
    fn commit<'a>(ctx: ZqCtx<'a>, cc: ZqCallInfo<'a>) -> Result<ZqValue<'a>, ZqError> {
        let p = get_trnx_payload_mut(ctx, &cc.this())?;
        p.closed = true;

        let job = Job::new(
            JobKind::Commit {
                tx_id: p.inner.tx_id,
            },
            Some(p.inner.tx_id),
        );

        p.inner
            .worker
            .promise(ctx, job, move |cx, result| match result {
                JobResult::Commit => Ok(ZqValue::undefined()),
                JobResult::Error(e) => Err(throw_sqlite_error(cx, e)),
                _ => Err(cx.throw_type("unexpected result type")),
            })
    }

    #[zq_method]
    fn rollback<'a>(ctx: ZqCtx<'a>, cc: ZqCallInfo<'a>) -> Result<ZqValue<'a>, ZqError> {
        let p = get_trnx_payload_mut(ctx, &cc.this())?;
        p.closed = true;

        let job = Job::new(
            JobKind::Rollback {
                tx_id: p.inner.tx_id,
            },
            Some(p.inner.tx_id),
        );

        p.inner
            .worker
            .promise(ctx, job, move |cx, result| match result {
                JobResult::Rollback => Ok(ZqValue::undefined()),
                JobResult::Error(e) => Err(throw_sqlite_error(cx, e)),
                _ => Err(cx.throw_type("unexpected result type")),
            })
    }

    #[zq_method]
    fn savepoint<'a>(ctx: ZqCtx<'a>, cc: ZqCallInfo<'a>) -> Result<ZqValue<'a>, ZqError> {
        let p = get_trnx_payload(ctx, &cc.this())?;

        let savepoint_name = format!("sp_{}", p.inner.tx_id);

        let job = Job::new(
            JobKind::Savepoint {
                name: savepoint_name.clone(),
            },
            Some(p.inner.tx_id),
        );

        let _ = p.inner.worker.call(ctx, job)?;

        JSSavepoint::new_instance(
            ctx,
            Savepoint::new(savepoint_name, p.inner.worker.clone(), p.inner.tx_id),
        )
    }
}

// ── Savepoint class ──

pub struct SavepointInner {
    name: String,
    worker: Worker,
    tx_id: u32,
}

pub struct Savepoint {
    inner: Arc<SavepointInner>,
}

impl Savepoint {
    pub fn new(name: String, worker: Worker, tx_id: u32) -> Self {
        Self {
            inner: Arc::new(SavepointInner {
                name,
                worker,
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
        Err(ctx.throw_type("use tx.savepoint() to create a Savepoint"))
    }

    #[zq_method]
    fn rollback<'a>(ctx: ZqCtx<'a>, cc: ZqCallInfo<'a>) -> Result<ZqValue<'a>, ZqError> {
        let this = cc.this();
        let p = JSSavepoint::payload(ctx, this).ok_or_else(|| ctx.throw_type("not a Savepoint"))?;

        let job = Job::new(
            JobKind::RollbackToSavepoint {
                name: p.inner.name.clone(),
            },
            Some(p.inner.tx_id),
        );

        p.inner
            .worker
            .promise(ctx, job, move |cx, result| match result {
                JobResult::RollbackToSavepoint => Ok(ZqValue::undefined()),
                JobResult::Error(e) => Err(throw_sqlite_error(cx, e)),
                _ => Err(cx.throw_type("unexpected result type")),
            })
    }

    #[zq_method]
    fn release<'a>(ctx: ZqCtx<'a>, cc: ZqCallInfo<'a>) -> Result<ZqValue<'a>, ZqError> {
        let this = cc.this();
        let p = JSSavepoint::payload(ctx, this).ok_or_else(|| ctx.throw_type("not a Savepoint"))?;

        let job = Job::new(
            JobKind::ReleaseSavepoint {
                name: p.inner.name.clone(),
            },
            Some(p.inner.tx_id),
        );

        p.inner
            .worker
            .promise(ctx, job, move |cx, result| match result {
                JobResult::ReleaseSavepoint => Ok(ZqValue::undefined()),
                JobResult::Error(e) => Err(throw_sqlite_error(cx, e)),
                _ => Err(cx.throw_type("unexpected result type")),
            })
    }
}
