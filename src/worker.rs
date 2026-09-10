// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright (c) 2025-2026 John Ray <996351336@qq.com>

//! Shared handle to a per-connection worker thread.
//!
//! Bundles the job/result channels and centralizes the common plumbing:
//! queueing a job, awaiting its result, and delivering it as a Promise.

use crossbeam_channel::{Receiver, Sender};
use zuqe_zapi::*;

use crate::database::{Job, JobResult};

/// A clonable handle to a database worker's channels.
///
/// All per-connection state (Database, Transaction, Savepoint, SqlIter) shares
/// one `Worker`; cloning it just clones the channel handles.
#[derive(Clone)]
pub(crate) struct Worker {
    tx: Sender<Job>,
    rx: Receiver<JobResult>,
}

impl Worker {
    pub(crate) fn new(tx: Sender<Job>, rx: Receiver<JobResult>) -> Self {
        Self { tx, rx }
    }

    /// Queue `job` for the worker. On a shut-down worker, reports a `TypeError`
    /// to the engine and returns `Err`.
    pub(crate) fn send(&self, ctx: ZqCtx<'_>, job: Job) -> Result<(), ZqError> {
        self.tx
            .send(job)
            .map_err(|_| ctx.throw_type("worker closed"))
    }

    /// Fire-and-forget send: `true` on success, `false` if the worker is gone.
    /// Used by `close()`, which may swallow the failure.
    pub(crate) fn try_send(&self, job: Job) -> bool {
        self.tx.send(job).is_ok()
    }

    /// Block until the worker produces the next result. On a shut-down worker,
    /// reports a `TypeError` to the engine and returns `Err`.
    pub(crate) fn recv(&self, ctx: ZqCtx<'_>) -> Result<JobResult, ZqError> {
        self.rx.recv().map_err(|_| ctx.throw_type("worker closed"))
    }

    /// Await the worker's next result as a Promise: `convert` runs on the JS
    /// thread once the worker replies and builds the resolved value (or rejects
    /// via `Err`). The blocking wait happens off-thread, so the JS thread is
    /// never stalled. Call [`Worker::send`] first to queue the job.
    pub(crate) fn spawn<'a, C>(&self, ctx: ZqCtx<'a>, convert: C) -> Result<ZqValue<'a>, ZqError>
    where
        C: for<'b> FnOnce(ZqCtx<'b>, JobResult) -> Result<ZqValue<'b>, ZqError> + 'static,
    {
        let rx = self.rx.clone();
        ctx.spawn_promise(
            move || -> JobResult {
                rx.recv()
                    .unwrap_or_else(|_| JobResult::Error("worker closed".to_string()))
            },
            convert,
        )
    }

    /// Queue `job` and await its result as a Promise (see [`Worker::send`] and
    /// [`Worker::spawn`]).
    pub(crate) fn execute<'a, C>(
        &self,
        ctx: ZqCtx<'a>,
        job: Job,
        convert: C,
    ) -> Result<ZqValue<'a>, ZqError>
    where
        C: for<'b> FnOnce(ZqCtx<'b>, JobResult) -> Result<ZqValue<'b>, ZqError> + 'static,
    {
        self.send(ctx, job)?;
        self.spawn(ctx, convert)
    }
}
