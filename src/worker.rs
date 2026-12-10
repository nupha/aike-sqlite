// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright (c) 2026 John Ray <996351336@qq.com>

//! Shared handle to a per-connection worker thread.
//!
//! Bundles the job channel and centralizes the common plumbing: queueing a
//! job and delivering its result as a Promise.
//!
//! Each job carries its own one-shot result slot, so a caller that gives up on
//! its result (an iterator awaiting a batch, a Promise nobody awaits) can never
//! steal another's — there is no shared result queue.
//!
//! The reply slot is the engine's own `PromiseResultSlot`. Settlement,
//! keep-alive and the polling job all belong to the engine
//! ([`ZqCtx::promise_with_result_slot`]); this module only queues work and
//! commits the answer from the worker thread. [`Reply`] commits a `"worker
//! closed"` error when a job is dropped unanswered, so no failure path — a
//! panicking worker, a discarded transaction block, a shut-down channel — can
//! leave a caller waiting forever.
//!
//! There is deliberately **no blocking variant**. A synchronous wait on the JS
//! thread can deadlock outright when the answer depends on other JS work — the
//! postgres module's `begin()` did exactly that (#288) — and even when it
//! cannot, it stalls the event loop for as long as the worker takes. Every
//! method therefore returns a Promise or a lazy iterator.

use std::sync::{Arc, mpsc::Sender};

use zuqe_zapi::*;

use crate::database::{Job, JobResult};

/// A clonable handle to a database worker's channels.
///
/// All per-connection state (Database, Transaction, Savepoint, SqlIter) shares
/// one `Worker`; cloning it just bumps the job-queue handle.
#[derive(Clone)]
pub(crate) struct Worker {
    /// Unbounded job queue. An unbounded channel is deliberate: the bounded one
    /// it replaced blocked a *producer* on `send` when the worker fell behind,
    /// and for a producer on the JS thread that means the event loop freezes
    /// until the database catches up — the same class of stall as a blocking
    /// `recv`. Backpressure is expressed as a pending Promise instead: a queued
    /// job is simply answered later. `Sender` is `Clone`, but the `Arc` keeps
    /// every clone sharing one handle.
    tx: Arc<Sender<Job>>,
}

impl Worker {
    pub(crate) fn new(tx: Sender<Job>) -> Self {
        Self { tx: Arc::new(tx) }
    }

    /// Queue `job` and return its result as a Promise: the worker commits the
    /// reply into the job's slot, and the engine settles the Promise by running
    /// `convert` on the JS thread (or rejecting via `Err`).
    pub(crate) fn promise<'a, C>(
        &self,
        ctx: ZqCtx<'a>,
        mut job: Job,
        convert: C,
    ) -> Result<ZqValue<'a>, ZqError>
    where
        C: for<'b> FnOnce(ZqCtx<'b>, JobResult) -> Result<ZqValue<'b>, ZqError> + 'static,
    {
        let (promise, slot) =
            ctx.promise_with_result_slot::<JobResult, _>(ZqPromiseKeepAlive::Always, &[], convert)?;
        job.reply = Some(Reply::new(slot.clone()));
        self.tx
            .send(job)
            .map_err(|_| ctx.throw_type("worker closed"))?;
        Ok(promise)
    }

    /// Queue `job` and hand back the slot its reply will be committed into.
    ///
    /// For callers that drive the slot themselves instead of returning a
    /// Promise — the lazy row iterator, which is re-polled by the event loop
    /// and must return `Wait` while a batch is in flight.
    pub(crate) fn request(
        &self,
        ctx: ZqCtx<'_>,
        mut job: Job,
    ) -> Result<ZqResultSlot<JobResult>, ZqError> {
        let slot = ctx.new_result_slot::<JobResult>()?;
        job.reply = Some(Reply::new(slot.clone()));
        self.tx
            .send(job)
            .map_err(|_| ctx.throw_type("worker closed"))?;
        Ok(slot)
    }

    /// Fire-and-forget send: `true` on success, `false` if the worker is gone.
    /// Used by `close()` / `CancelQuery`, which may swallow the failure.
    pub(crate) fn try_send(&self, mut job: Job) -> bool {
        job.reply = None;
        self.tx.send(job).is_ok()
    }
}

/// The worker's end of one job's reply slot.
///
/// Commit with [`send`](Self::send). Dropping it unanswered — a panicking
/// worker, a block discarded at close, a channel that shut down — commits a
/// `"worker closed"` error instead, so the caller's Promise settles rather
/// than hanging. That makes the old `Disconnected` reply path unnecessary.
pub(crate) struct Reply {
    slot: Option<ZqResultSlot<JobResult>>,
}

impl Reply {
    pub(crate) fn new(slot: ZqResultSlot<JobResult>) -> Self {
        Self { slot: Some(slot) }
    }

    /// Commit one result. The slot is single-use, so this consumes the reply;
    /// any later drop finds nothing to settle.
    pub(crate) fn send(mut self, result: JobResult) {
        if let Some(slot) = self.slot.take() {
            let _ = slot.commit(result);
        }
    }
}

impl Drop for Reply {
    fn drop(&mut self) {
        if let Some(slot) = self.slot.take() {
            let _ = slot.commit(JobResult::Error("worker closed".to_string()));
        }
    }
}

impl std::fmt::Debug for Reply {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Reply")
            .field("pending", &self.slot.is_some())
            .finish()
    }
}
