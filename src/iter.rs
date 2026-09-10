// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright (c) 2025-2026 John Ray <996351336@qq.com>

//! Shared async iterator for SQL query results.

use crossbeam_channel::{Receiver, Sender};
use zuqe_zapi::*;

use crate::{
    database::{Job, JobKind, JobResult},
    util,
};

/// Lazy async iterator that fetches rows one at a time from the worker thread.
pub(crate) struct SqlIter {
    query_id: u64,
    worker_tx: Sender<Job>,
    worker_rx: Receiver<JobResult>,
    column_names: Vec<String>,
    safe_integers: bool,
    done: bool,
}

impl SqlIter {
    pub fn new(
        query_id: u64,
        worker_tx: Sender<Job>,
        worker_rx: Receiver<JobResult>,
        column_names: Vec<String>,
        safe_integers: bool,
    ) -> Self {
        Self {
            query_id,
            worker_tx,
            worker_rx,
            column_names,
            safe_integers,
            done: false,
        }
    }
}

impl ZqAsyncIterable for SqlIter {
    fn next<'a>(&mut self, ctx: ZqCtx<'a>) -> Result<AsyncIterResult<'a>, ZqError> {
        if self.done {
            return Ok(AsyncIterResult::Done);
        }

        // Send FetchNextRow request to worker
        self.worker_tx
            .send(Job {
                kind: JobKind::FetchNextRow {
                    query_id: self.query_id,
                },
                tnx_id: None,
            })
            .map_err(|e| ctx.throw(ZqErrorType::Type, &e.to_string()))?;

        // Wait for the row
        let result = self
            .worker_rx
            .recv()
            .map_err(|e| ctx.throw(ZqErrorType::Type, &e.to_string()))?;

        match result {
            JobResult::QueryRow { query_id, row } if query_id == self.query_id => match row {
                Some(values) => {
                    let obj = ctx.new_object()?;
                    for (i, val) in values.iter().enumerate() {
                        let col_name = self
                            .column_names
                            .get(i)
                            .map(|s| s.as_str())
                            .unwrap_or("col");
                        obj.set_str(
                            ctx,
                            col_name,
                            util::sqlite_value_to_js_value(ctx, val, self.safe_integers)?,
                        )?;
                    }
                    Ok(AsyncIterResult::Value(obj))
                }
                None => {
                    self.done = true;
                    Ok(AsyncIterResult::Done)
                }
            },
            JobResult::Error(e) => {
                self.done = true;
                Err(ctx.throw(ZqErrorType::Type, &e))
            }
            _ => {
                self.done = true;
                Err(ctx.throw(ZqErrorType::Type, "unexpected result type"))
            }
        }
    }
}
