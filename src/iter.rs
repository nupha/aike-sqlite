// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright (c) 2025-2026 John Ray <996351336@qq.com>

//! Shared async iterator for SQL query results.

use zuqe_zapi::*;

use crate::{
    database::{Job, JobKind, JobResult},
    util,
    worker::Worker,
};

/// Lazy async iterator that fetches rows one at a time from the worker thread.
pub(crate) struct SqlIter {
    query_id: u64,
    worker: Worker,
    column_names: Vec<String>,
    safe_integers: bool,
    done: bool,
}

impl Drop for SqlIter {
    fn drop(&mut self) {
        // If the JS side abandoned the cursor without draining it, tell the
        // worker to drop the ActiveQuery so it doesn't leak until close().
        if !self.done {
            self.worker.try_send(Job {
                kind: JobKind::CancelQuery {
                    query_id: self.query_id,
                },
                tnx_id: None,
            });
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
            done: false,
        }
    }
}

impl ZqAsyncIterable for SqlIter {
    fn next<'a>(&mut self, ctx: ZqCtx<'a>) -> Result<AsyncIterResult<'a>, ZqError> {
        if self.done {
            return Ok(AsyncIterResult::Done);
        }

        // Send FetchNextRow request to worker, then wait for the row.
        self.worker.send(
            ctx,
            Job {
                kind: JobKind::FetchNextRow {
                    query_id: self.query_id,
                },
                tnx_id: None,
            },
        )?;
        let result = self.worker.recv(ctx)?;

        match result {
            JobResult::QueryRow { query_id, row } if query_id == self.query_id => match row {
                Some(values) => {
                    let obj = ZqValue::new_object(ctx)?;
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
                Err(ctx.throw_type(&e))
            }
            _ => {
                self.done = true;
                Err(ctx.throw_type("unexpected result type"))
            }
        }
    }
}
