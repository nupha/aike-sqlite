// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright (c) 2025-2026 John Ray <996351336@qq.com>

//! Shared handle to a per-connection worker thread.
//!
//! Bundles the job channel and centralizes the common plumbing:
//! queueing a job, awaiting its result, and delivering it as a Promise.
//!
//! Each job carries its own one-shot reply channel, so concurrent consumers
//! (JS-thread blocking recv vs background spawn) can never steal each
//! other's results — there is no shared result queue.

use crossbeam_channel::{unbounded, Receiver, Sender};
use zuqe_zapi::*;

use crate::database::{Job, JobResult};

/// A clonable handle to a database worker's channels.
///
/// All per-connection state (Database, Transaction, Savepoint, SqlIter) shares
/// one `Worker`; cloning it just clones the job-queue sender.
#[derive(Clone)]
pub(crate) struct Worker {
    tx: Sender<Job>,
}

impl Worker {
    pub(crate) fn new(tx: Sender<Job>) -> Self {
        Self { tx }
    }

    /// Attach a fresh reply channel to `job` and queue it. On a shut-down
    /// worker, reports a `TypeError` to the engine and returns `Err`.
    fn send_await(
        &self,
        ctx: ZqCtx<'_>,
        mut job: Job,
    ) -> Result<Receiver<JobResult>, ZqError> {
        let (reply, rx) = unbounded();
        job.reply = Some(reply);
        self.tx
            .send(job)
            .map_err(|_| ctx.throw_type("worker closed"))?;
        Ok(rx)
    }

    /// Queue `job` and block the JS thread until the worker replies.
    pub(crate) fn call(&self, ctx: ZqCtx<'_>, job: Job) -> Result<JobResult, ZqError> {
        let rx = self.send_await(ctx, job)?;
        rx.recv().map_err(|_| ctx.throw_type("worker closed"))
    }

    /// Queue `job` and await its result as a Promise: the blocking wait
    /// happens off-thread; `convert` runs on the JS thread once the worker
    /// replies and builds the resolved value (or rejects via `Err`).
    pub(crate) fn promise<'a, C>(
        &self,
        ctx: ZqCtx<'a>,
        job: Job,
        convert: C,
    ) -> Result<ZqValue<'a>, ZqError>
    where
        C: for<'b> FnOnce(ZqCtx<'b>, JobResult) -> Result<ZqValue<'b>, ZqError> + 'static,
    {
        let rx = self.send_await(ctx, job)?;
        ctx.spawn_promise(
            move || -> JobResult {
                rx.recv()
                    .unwrap_or_else(|_| JobResult::Error("worker closed".to_string()))
            },
            convert,
        )
    }

    /// Fire-and-forget send: `true` on success, `false` if the worker is gone.
    /// Used by `close()` / `CancelQuery`, which may swallow the failure.
    pub(crate) fn try_send(&self, mut job: Job) -> bool {
        job.reply = None;
        self.tx.send(job).is_ok()
    }
}
