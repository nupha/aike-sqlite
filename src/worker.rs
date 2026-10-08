// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright (c) 2026 John Ray <996351336@qq.com>

//! Shared handle to a per-connection worker thread.
//!
//! Bundles the job channel and centralizes the common plumbing:
//! queueing a job, awaiting its result, and delivering it as a Promise.
//!
//! Each job carries its own one-shot reply channel, so a caller that gives up
//! on its result (an iterator awaiting a batch, a Promise nobody awaits) can
//! never steal another's — there is no shared result queue.
//!
//! The reply channel is a zapi wake channel, so the worker's `send` wakes the
//! parked event loop. The JS side therefore settles a call from an event-loop
//! job ([`ReplyJob`]) instead of parking a thread on `recv`: one queue hop and
//! one wake per call, no OS thread per call, and nothing blocked on the JS
//! thread while SQLite works.

use std::sync::{
    mpsc::{Receiver, SyncSender, TryRecvError},
    Arc,
};

use zuqe_zapi::*;

use crate::database::{Job, JobResult};

/// A clonable handle to a database worker's channels.
///
/// All per-connection state (Database, Transaction, Savepoint, SqlIter) shares
/// one `Worker`; cloning it just bumps the job-queue handle.
#[derive(Clone)]
pub(crate) struct Worker {
    /// Bounded job queue: a producer that outruns the worker blocks instead of
    /// growing the queue without limit. `SyncSender` is deliberately not
    /// `Clone`, hence the `Arc` — that is what makes `Worker` clonable.
    tx: Arc<SyncSender<Job>>,
}

impl Worker {
    pub(crate) fn new(tx: SyncSender<Job>) -> Self {
        Self { tx: Arc::new(tx) }
    }

    /// Attach a fresh reply channel to `job` and queue it, handing back the
    /// receiving end. On a shut-down worker, reports a `TypeError` to the
    /// engine and returns `Err`.
    pub(crate) fn request(
        &self,
        ctx: ZqCtx<'_>,
        mut job: Job,
    ) -> Result<Receiver<JobResult>, ZqError> {
        let (reply, rx) = ctx.make_wake_channel::<JobResult>();
        job.reply = Some(reply);
        self.tx
            .send(job)
            .map_err(|_| ctx.throw_type("worker closed"))?;
        Ok(rx)
    }

    /// Queue `job` and block the JS thread until the worker replies.
    ///
    /// Reserved for jobs whose answer never touches the database file —
    /// `BEGIN`, `SAVEPOINT`, statement prepare. Those are cheap enough that a
    /// Promise would cost more than it saves, and keeping them synchronous is
    /// what lets `db.query()` throw a bad-SQL error at the call site. Anything
    /// that can do I/O goes through [`Worker::promise`].
    pub(crate) fn call(&self, ctx: ZqCtx<'_>, job: Job) -> Result<JobResult, ZqError> {
        self.request(ctx, job)?
            .recv()
            .map_err(|_| ctx.throw_type("worker closed"))
    }

    /// Queue `job` and return its result as a Promise: the worker replies on
    /// the job's wake channel, and `convert` runs on the JS thread once the
    /// reply arrives (or rejects via `Err`).
    pub(crate) fn promise<'a, C>(
        &self,
        ctx: ZqCtx<'a>,
        job: Job,
        convert: C,
    ) -> Result<ZqValue<'a>, ZqError>
    where
        C: for<'b> FnOnce(ZqCtx<'b>, JobResult) -> Result<ZqValue<'b>, ZqError> + 'static,
    {
        let rx = self.request(ctx, job)?;
        let cap = ctx.new_promise_capability()?;
        ctx.add_job(ReplyJob {
            rx,
            convert: Some(convert),
            promise: cap.promise.raw(),
            resolve: cap.resolve.raw(),
            reject: cap.reject.raw(),
        });
        Ok(cap.promise)
    }

    /// Fire-and-forget send: `true` on success, `false` if the worker is gone.
    /// Used by `close()` / `CancelQuery`, which may swallow the failure.
    pub(crate) fn try_send(&self, mut job: Job) -> bool {
        job.reply = None;
        self.tx.send(job).is_ok()
    }
}

/// Event-loop job that settles one Promise from a worker reply.
///
/// Poll-once-per-tick, exactly like a queue job: an empty channel returns
/// [`ZqPoll::Again`] and the worker's send wakes the loop, so no thread ever
/// blocks on the reply. Holding the loop while pending is correct — a pending
/// Promise is real pending work.
struct ReplyJob<C> {
    rx: Receiver<JobResult>,
    convert: Option<C>,
    /// Raw handles of the capability. The Promise is rooted by the host while
    /// pending; the resolving functions are not reachable from it, so `trace`
    /// has to keep them alive until they are called.
    promise: ZqRawValue,
    resolve: ZqRawValue,
    reject: ZqRawValue,
}

impl<C> ZqGcTrace for ReplyJob<C> {
    fn trace(&self, gcx: &mut ZqGcTraceCtx) {
        let _ = gcx.mark(self.promise);
        let _ = gcx.mark(self.resolve);
        let _ = gcx.mark(self.reject);
    }
}

impl<C> ZqJob for ReplyJob<C>
where
    C: for<'b> FnOnce(ZqCtx<'b>, JobResult) -> Result<ZqValue<'b>, ZqError> + 'static,
{
    fn run(&mut self, cx: ZqCtx<'_>) -> ZqPoll {
        let result = match self.rx.try_recv() {
            // Nothing yet: stay registered until the worker wakes the loop.
            Err(TryRecvError::Empty) => return ZqPoll::Again,
            // The worker died without replying. Report it as a failed job so
            // the rejection reason is the same as for any other error, and so
            // a dead worker can never park the loop forever.
            Err(TryRecvError::Disconnected) => JobResult::Error("worker closed".to_string()),
            Ok(result) => result,
        };

        let convert = self
            .convert
            .take()
            .expect("reply job: convert consumed twice");
        // The context is per tick and must not be captured across ticks.
        match convert(cx, result) {
            Ok(v) => {
                let _ = cx.call_function(ZqValue::from(self.resolve), ZqValue::undefined(), &[v]);
            }
            Err(_) => {
                // A JS exception reported by convert becomes the rejection
                // reason and is consumed; otherwise reject generically.
                let reason = cx.take_exception();
                let reason = if reason.is_undefined() {
                    ZqValue::new_string(cx, "async work failed").unwrap()
                } else {
                    reason
                };
                let _ =
                    cx.call_function(ZqValue::from(self.reject), ZqValue::undefined(), &[reason]);
            }
        }
        ZqPoll::Done
    }
}
