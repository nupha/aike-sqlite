// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright (c) 2026 John Ray <996351336@qq.com>

//! Shared async iterator for SQL query results.

use std::{
    collections::VecDeque,
    sync::mpsc::{Receiver, TryRecvError},
};

use zuqe_zapi::*;

use crate::{
    database::{Job, JobKind, JobResult},
    util,
    worker::Worker,
};

/// Rows asked for per worker round trip. One job answers with a whole batch,
/// so a scan of N rows costs ceil(N / BATCH_ROWS) queue hops instead of N, and
/// the JS thread waits at most once per batch.
const BATCH_ROWS: usize = 64;

/// Where the cursor is in its lifecycle.
enum Phase {
    /// `QueryStart` has not been answered yet. The statement is prepared on the
    /// worker's first chance — that is what makes `db.query()` a plain handle
    /// instead of a blocking call.
    Starting,
    /// The cursor exists on the worker; batches are pulled from it.
    Streaming { query_id: u64 },
    /// Rows are exhausted (or the cursor broke) — nothing more will come.
    Done,
}

/// Lazy async iterator that pulls rows from the worker thread in batches.
///
/// Nothing is sent to the worker until the first `next()`. `db.query()` used to
/// prepare the statement synchronously so a bad-SQL error surfaced at the call
/// site; that required blocking the JS thread on the worker's reply, which
/// stalls the event loop for as long as the worker is busy with anything else.
/// Preparing lazily costs only the call-site error — the same error now rejects
/// the first `next()`, which every caller reaches anyway inside `for await`.
///
/// `next` never blocks: while a reply is in flight it returns
/// [`AsyncIterResult::Wait`], and the reply's send wakes the loop, which
/// re-enters `next` on the next tick.
pub(crate) struct SqlIter {
    worker: Worker,
    /// Statements run inside a block carry its id; `None` is autocommit.
    tnx_id: Option<u32>,
    /// The statement, kept until `Starting` has been answered.
    sql: String,
    params: Vec<rusqlite::types::Value>,
    phase: Phase,
    column_names: Vec<String>,
    safe_integers: bool,
    /// Rows already received but not yet handed to JS.
    rows: VecDeque<Vec<rusqlite::types::Value>>,
    /// One wake-aware channel per cursor: the worker sends exactly one
    /// `JobResult` per request, and the send wakes the parked loop, which
    /// re-enters `next` on the next tick. A cursor is continuous, so it owns a
    /// stream channel rather than a one-shot result slot.
    tx: ZqWakeSender<JobResult>,
    rx: Receiver<JobResult>,
    /// A request is in flight. At most one is outstanding, so the buffered rows
    /// stay bounded by `BATCH_ROWS`.
    inflight: bool,
}

impl Drop for SqlIter {
    fn drop(&mut self) {
        // If the JS side abandoned the cursor without draining it, tell the
        // worker to drop the ActiveQuery so it doesn't leak until close(). A
        // cursor still in `Starting` never created one, so there is nothing to
        // cancel (the start request is dropped along with this struct).
        if let Phase::Streaming { query_id } = self.phase {
            // Fire-and-forget: no reply channel, worker just drops the cursor.
            self.worker
                .try_send(Job::new(JobKind::CancelQuery { query_id }, None));
        }
    }
}

impl SqlIter {
    pub fn new(
        worker: Worker,
        tnx_id: Option<u32>,
        sql: String,
        params: Vec<rusqlite::types::Value>,
        safe_integers: bool,
        tx: ZqWakeSender<JobResult>,
        rx: Receiver<JobResult>,
    ) -> Self {
        Self {
            worker,
            tnx_id,
            sql,
            params,
            phase: Phase::Starting,
            column_names: Vec::new(),
            safe_integers,
            rows: VecDeque::new(),
            tx,
            rx,
            inflight: false,
        }
    }

    /// Queue a request unless one is already in flight, so a `Wait` tick never
    /// doubles up on the worker. `Starting` asks for the cursor, `Streaming`
    /// asks for its next batch.
    fn request_next(&mut self, ctx: ZqCtx<'_>) -> Result<(), ZqError> {
        if self.inflight {
            return Ok(());
        }
        let kind = match self.phase {
            Phase::Starting => JobKind::QueryStart {
                sql: std::mem::take(&mut self.sql),
                params: std::mem::take(&mut self.params),
            },
            Phase::Streaming { query_id } => JobKind::FetchRows {
                query_id,
                max_rows: BATCH_ROWS,
            },
            Phase::Done => return Ok(()),
        };
        // One reply per job over the cursor's stream channel.
        self.worker
            .request(ctx, Job::new(kind, self.tnx_id), self.tx.clone())?;
        self.inflight = true;
        Ok(())
    }

    /// Fold one reply into the iterator's state.
    fn accept(&mut self, ctx: ZqCtx<'_>, result: JobResult) -> Result<(), ZqError> {
        self.inflight = false;
        match result {
            JobResult::QueryStart {
                query_id,
                column_names,
            } => {
                self.column_names = column_names;
                self.phase = Phase::Streaming { query_id };
                Ok(())
            }
            JobResult::Rows {
                rows, exhausted, ..
            } => {
                // `exhausted` is the only end-of-stream signal: a short batch
                // is not the end, and an empty one only is when the flag says
                // so. Without it the final `for await` probe would fetch from a
                // cursor that is already gone.
                if exhausted {
                    self.phase = Phase::Done;
                }
                self.rows.extend(rows);
                Ok(())
            }
            JobResult::Error(e) => {
                self.phase = Phase::Done;
                Err(ctx.throw_type(&e))
            }
            _ => {
                self.phase = Phase::Done;
                Err(ctx.throw_type("unexpected result type"))
            }
        }
    }
}

impl ZqAsyncIterable for SqlIter {
    fn next<'a>(&mut self, ctx: ZqCtx<'a>) -> Result<AsyncIterResult<'a>, ZqError> {
        loop {
            if let Some(values) = self.rows.pop_front() {
                let row = util::build_row(ctx, &self.column_names, &values, self.safe_integers)?;
                return Ok(AsyncIterResult::Value(row));
            }
            if matches!(self.phase, Phase::Done) {
                return Ok(AsyncIterResult::Done);
            }

            self.request_next(ctx)?;

            match self.rx.try_recv() {
                Ok(result) => self.accept(ctx, result)?,
                // Still working: let the loop run other work and come back.
                Err(TryRecvError::Empty) => return Ok(AsyncIterResult::Wait),
                // Every sender is gone without an answer, so the batch can
                // never arrive.
                Err(TryRecvError::Disconnected) => {
                    self.phase = Phase::Done;
                    return Err(ctx.throw_type("worker closed"));
                }
            }
        }
    }
}
