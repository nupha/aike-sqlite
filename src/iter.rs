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

/// Lazy async iterator that pulls rows from the worker thread in batches.
///
/// `next` never blocks the JS thread: while the worker's reply is still in
/// flight it returns [`AsyncIterResult::Wait`], and the reply's send wakes the
/// loop, which re-enters `next` on the next tick.
pub(crate) struct SqlIter {
    query_id: u64,
    worker: Worker,
    column_names: Vec<String>,
    safe_integers: bool,
    /// Rows already received but not yet handed to JS.
    rows: VecDeque<Vec<rusqlite::types::Value>>,
    /// Receiving end of the fetch in flight. Kept across ticks because `Wait`
    /// re-enters `next` before the worker has answered; at most one fetch is
    /// ever outstanding, so the buffered rows stay bounded by `BATCH_ROWS`.
    inflight: Option<Receiver<JobResult>>,
    done: bool,
}

impl Drop for SqlIter {
    fn drop(&mut self) {
        // If the JS side abandoned the cursor without draining it, tell the
        // worker to drop the ActiveQuery so it doesn't leak until close().
        if !self.done {
            // Fire-and-forget: no reply channel, worker just drops the cursor.
            self.worker.try_send(Job::new(
                JobKind::CancelQuery {
                    query_id: self.query_id,
                },
                None,
            ));
        }
    }
}

impl SqlIter {
    pub fn new(
        query_id: u64,
        worker: Worker,
        column_names: Vec<String>,
        safe_integers: bool,
    ) -> Self {
        Self {
            query_id,
            worker,
            column_names,
            safe_integers,
            rows: VecDeque::new(),
            inflight: None,
            done: false,
        }
    }

    /// Queue a batch fetch unless one is already in flight, so a `Wait` tick
    /// never doubles up on the worker.
    fn fetch(&mut self, ctx: ZqCtx<'_>) -> Result<(), ZqError> {
        if self.inflight.is_some() {
            return Ok(());
        }
        // Per-fetch reply channel: this fetch only ever sees its own batch.
        let rx = self.worker.request(
            ctx,
            Job::new(
                JobKind::FetchRows {
                    query_id: self.query_id,
                    max_rows: BATCH_ROWS,
                },
                None,
            ),
        )?;
        self.inflight = Some(rx);
        Ok(())
    }
}

impl ZqAsyncIterable for SqlIter {
    fn next<'a>(&mut self, ctx: ZqCtx<'a>) -> Result<AsyncIterResult<'a>, ZqError> {
        loop {
            if let Some(values) = self.rows.pop_front() {
                let row = util::build_row(ctx, &self.column_names, &values, self.safe_integers)?;
                return Ok(AsyncIterResult::Value(row));
            }
            if self.done {
                return Ok(AsyncIterResult::Done);
            }

            self.fetch(ctx)?;

            // Owned result, so the borrow of `self.inflight` ends here.
            let Some(result) = self.inflight.as_ref().map(|rx| rx.try_recv()) else {
                return Ok(AsyncIterResult::Done);
            };
            match result {
                Ok(JobResult::Rows {
                    query_id,
                    rows,
                    exhausted,
                }) if query_id == self.query_id => {
                    self.inflight = None;
                    // End of stream: either this batch said so, or it came back
                    // empty. Without the flag the final probe `for await` makes
                    // after the last row would fetch from a dropped cursor.
                    self.done = exhausted || rows.is_empty();
                    self.rows.extend(rows);
                }
                Ok(JobResult::Error(e)) => {
                    self.inflight = None;
                    self.done = true;
                    return Err(ctx.throw_type(&e));
                }
                Ok(_) => {
                    self.inflight = None;
                    self.done = true;
                    return Err(ctx.throw_type("unexpected result type"));
                }
                // Still working: let the loop run other work and come back.
                Err(TryRecvError::Empty) => return Ok(AsyncIterResult::Wait),
                Err(TryRecvError::Disconnected) => {
                    self.inflight = None;
                    self.done = true;
                    return Err(ctx.throw_type("worker closed"));
                }
            }
        }
    }
}
