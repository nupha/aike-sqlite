// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright (c) 2026 John Ray <996351336@qq.com>

//! Shared handle to a per-connection worker thread.
//!
//! Bundles the job channel and centralizes the common plumbing: queueing a
//! job and delivering its reply — a Promise for one-shot work, a channel batch
//! for a cursor.
//!
//! Each job replies to its own target: a Promise reply uses the engine's
//! one-shot result slot; a cursor's batches stream over a wake-aware channel.
//! Neither shares a result queue with another caller.
//!
//! Settlement, keep-alive and the polling job all belong to the engine
//! ([`ZqCtx::promise_with_result_slot`] for a Promise, a channel receiver for a
//! cursor); this module only queues work and delivers the answer from the
//! worker thread. [`Reply`] delivers a `"worker closed"` error when a job is
//! dropped unanswered, so no failure path — a panicking worker, a discarded
//! transaction block, a shut-down channel — can leave a caller waiting forever.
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
        job.reply = Some(Reply::slot(slot.clone()));
        self.tx
            .send(job)
            .map_err(|_| ctx.throw_type("worker closed"))?;
        Ok(promise)
    }

    /// Queue `job` and send its reply over `tx`.
    ///
    /// For callers that drive the stream themselves instead of returning a
    /// Promise — the lazy row iterator, which is re-polled by the event loop
    /// and returns `Wait` while a batch is in flight. Each job sends exactly one
    /// `JobResult`, so a cursor's batches arrive in order without a slot per
    /// request.
    pub(crate) fn request(
        &self,
        ctx: ZqCtx<'_>,
        mut job: Job,
        tx: ZqWakeSender<JobResult>,
    ) -> Result<(), ZqError> {
        job.reply = Some(Reply::channel(tx));
        self.tx
            .send(job)
            .map_err(|_| ctx.throw_type("worker closed"))?;
        Ok(())
    }

    /// Fire-and-forget send: `true` on success, `false` if the worker is gone.
    /// Used by `close()` / `CancelQuery`, which may swallow the failure.
    pub(crate) fn try_send(&self, mut job: Job) -> bool {
        job.reply = None;
        self.tx.send(job).is_ok()
    }
}

/// The worker's end of one job's reply.
///
/// A Promise reply commits into the engine's result slot; a cursor reply sends
/// one `JobResult` over its wake channel. Either delivery wakes the parked
/// loop. Dropping a reply unanswered — a panicking worker, a block discarded at
/// close, a channel that shut down — delivers a `"worker closed"` error
/// instead, so the caller settles rather than hanging.
pub(crate) enum Reply {
    Slot(Option<ZqResultSlot<JobResult>>),
    Channel(Option<ZqWakeSender<JobResult>>),
}

impl Reply {
    pub(crate) fn slot(slot: ZqResultSlot<JobResult>) -> Self {
        Self::Slot(Some(slot))
    }

    pub(crate) fn channel(tx: ZqWakeSender<JobResult>) -> Self {
        Self::Channel(Some(tx))
    }

    /// Deliver one result. The reply target is single-use, so this consumes
    /// it; any later drop finds nothing to settle.
    pub(crate) fn send(mut self, result: JobResult) {
        match &mut self {
            Self::Slot(slot) => {
                if let Some(slot) = slot.take() {
                    let _ = slot.commit(result);
                }
            }
            Self::Channel(tx) => {
                if let Some(tx) = tx.take() {
                    let _ = tx.send(result);
                }
            }
        }
    }
}

impl Drop for Reply {
    fn drop(&mut self) {
        let msg = JobResult::Error("worker closed".to_string());
        match self {
            Self::Slot(slot) => {
                if let Some(slot) = slot.take() {
                    let _ = slot.commit(msg);
                }
            }
            Self::Channel(tx) => {
                if let Some(tx) = tx.take() {
                    let _ = tx.send(msg);
                }
            }
        }
    }
}

impl std::fmt::Debug for Reply {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let pending = match self {
            Self::Slot(slot) => slot.is_some(),
            Self::Channel(tx) => tx.is_some(),
        };
        f.debug_struct("Reply").field("pending", &pending).finish()
    }
}
