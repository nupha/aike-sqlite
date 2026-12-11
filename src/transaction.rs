// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright (c) 2026 John Ray <996351336@qq.com>

//! Transaction class (run/query on an open block, commit/rollback)

use std::sync::Arc;

use zuqe_zapi::{
    macros::{zq_class, zq_class_impl, zq_method},
    *,
};

use crate::{
    database::{Job, JobKind, JobResult},
    iter::SqlIter,
    util::{self, build_changes, js_args_to_sqlite, throw_sqlite_error},
    worker::Worker,
};

struct TnxInner {
    tx_id: u32,
    worker: Worker,
    safe_integers: bool,
}

pub struct Transaction {
    inner: Arc<TnxInner>,
}

impl Transaction {
    pub fn new(tx_id: u32, worker: Worker, safe_integers: bool) -> Self {
        Self {
            inner: Arc::new(TnxInner {
                tx_id,
                worker,
                safe_integers,
            }),
        }
    }
}

impl ZqGcTrace for Transaction {
    fn trace(&self, _ctx: &mut ZqGcTraceCtx) {}
}

/// Runs `f` against the `this` payload. A committed/rolled-back transaction has
/// no payload (taken by commit()/rollback()), so any further method throws.
fn with_trnx_payload<'a, R>(
    ctx: ZqCtx<'a>,
    this: ZqValue<'a>,
    f: impl FnOnce(&Transaction) -> Result<R, ZqError>,
) -> Result<R, ZqError> {
    JSTransaction::with_payload(this, f).ok_or_else(|| ctx.throw_type("transaction is closed"))?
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
        with_trnx_payload(ctx, cc.this(), |p| {
            if cc.is_empty() {
                return Err(ctx.throw_type("`sql` is required"));
            }

            let sql = cc.arg(0).string_read_utf8(ctx)?;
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
        })
    }

    #[zq_method]
    fn query<'a>(ctx: ZqCtx<'a>, cc: ZqCallInfo<'a>) -> Result<ZqValue<'a>, ZqError> {
        with_trnx_payload(ctx, cc.this(), |p| {
            if cc.is_empty() {
                return Err(ctx.throw_type("`sql` is required"));
            }

            let sql = cc.arg(0).string_read_utf8(ctx)?;
            let params = js_args_to_sqlite(ctx, &cc, 1)?;

            // Lazily started, exactly like `Database.query`: the cursor is
            // prepared on the first `next()`, never by blocking this call.
            let safe_integers = p.inner.safe_integers;
            let (tx, rx) = ctx.wake_channel::<JobResult>();
            ctx.new_async_iterator(SqlIter::new(
                p.inner.worker.clone(),
                Some(p.inner.tx_id),
                sql,
                params,
                safe_integers,
                tx,
                rx,
            ))
        })
    }

    #[zq_method]
    fn queryOne<'a>(ctx: ZqCtx<'a>, cc: ZqCallInfo<'a>) -> Result<ZqValue<'a>, ZqError> {
        with_trnx_payload(ctx, cc.this(), |p| {
            if cc.is_empty() {
                return Err(ctx.throw_type("`sql` is required"));
            }

            let sql = cc.arg(0).string_read_utf8(ctx)?;
            let params = js_args_to_sqlite(ctx, &cc, 1)?;

            let job = Job::new(JobKind::QueryOne { sql, params }, Some(p.inner.tx_id));

            let safe_integers = p.inner.safe_integers;
            p.inner
                .worker
                .promise(ctx, job, move |cx, result| match result {
                    JobResult::QueryOne { row, column_names } => match row {
                        Some(values) => util::build_row(cx, &column_names, &values, safe_integers),
                        None => Ok(ZqValue::null()),
                    },
                    JobResult::Error(e) => Err(throw_sqlite_error(cx, e)),
                    _ => Err(cx.throw_type("unexpected result type")),
                })
        })
    }

    /// Single body dispatched to both JS names by magic: 0 = commit, 1 =
    /// rollback.
    #[zq_method(name = "commit", magic = 0)]
    #[zq_method(name = "rollback", magic = 1)]
    fn commit_or_rollback<'a>(ctx: ZqCtx<'a>, cc: ZqCallInfo<'a>) -> Result<ZqValue<'a>, ZqError> {
        // Take the payload synchronously so the tx is closed (payload-less)
        // even if the returned promise is never awaited.
        let p = JSTransaction::take_payload(ctx, cc.this())
            .ok_or_else(|| ctx.throw_type("transaction is closed"))?;

        let kind = if cc.magic() == 0 {
            JobKind::Commit {
                tx_id: p.inner.tx_id,
            }
        } else {
            JobKind::Rollback {
                tx_id: p.inner.tx_id,
            }
        };
        let job = Job::new(kind, Some(p.inner.tx_id));

        p.inner
            .worker
            .promise(ctx, job, move |cx, result| match result {
                JobResult::Commit | JobResult::Rollback => Ok(ZqValue::undefined()),
                JobResult::Error(e) => Err(throw_sqlite_error(cx, e)),
                _ => Err(cx.throw_type("unexpected result type")),
            })
    }

    /// Create a savepoint. Asynchronous like `Database.begin()`: the worker may
    /// be busy with an earlier statement of this very transaction, so the reply
    /// has to be awaited rather than received on the JS thread.
    #[zq_method]
    fn savepoint<'a>(ctx: ZqCtx<'a>, cc: ZqCallInfo<'a>) -> Result<ZqValue<'a>, ZqError> {
        with_trnx_payload(ctx, cc.this(), |p| {
            let savepoint_name = format!("sp_{}", p.inner.tx_id);
            let worker = p.inner.worker.clone();
            let tx_id = p.inner.tx_id;

            p.inner.worker.promise(
                ctx,
                Job::new(
                    JobKind::Savepoint {
                        name: savepoint_name.clone(),
                    },
                    Some(tx_id),
                ),
                move |cx, result| match result {
                    JobResult::Savepoint => {
                        JSSavepoint::new_instance(cx, Savepoint::new(savepoint_name, worker, tx_id))
                    }
                    JobResult::Error(e) => Err(throw_sqlite_error(cx, e)),
                    _ => Err(cx.throw_type("unexpected result type")),
                },
            )
        })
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

/// Runs `f` against the `this` payload; a foreign instance throws instead of
/// dereferencing it.
fn with_savepoint_payload<'a, R>(
    ctx: ZqCtx<'a>,
    this: ZqValue<'a>,
    f: impl FnOnce(&Savepoint) -> Result<R, ZqError>,
) -> Result<R, ZqError> {
    JSSavepoint::with_payload(this, f).ok_or_else(|| ctx.throw_type("not a Savepoint"))?
}

#[zq_class_impl]
#[allow(non_snake_case)]
impl JSSavepoint {
    fn constructor<'a>(ctx: ZqCtx<'a>, _: ZqCallInfo<'a>) -> Result<ZqValue<'a>, ZqError> {
        Err(ctx.throw_type("use tx.savepoint() to create a Savepoint"))
    }

    #[zq_method]
    fn rollback<'a>(ctx: ZqCtx<'a>, cc: ZqCallInfo<'a>) -> Result<ZqValue<'a>, ZqError> {
        with_savepoint_payload(ctx, cc.this(), |p| {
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
        })
    }

    #[zq_method]
    fn release<'a>(ctx: ZqCtx<'a>, cc: ZqCallInfo<'a>) -> Result<ZqValue<'a>, ZqError> {
        with_savepoint_payload(ctx, cc.this(), |p| {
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
        })
    }
}
