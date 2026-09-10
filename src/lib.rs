// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright (c) 2025-2026 John Ray <996351336@qq.com>

mod database;
mod iter;
mod transaction;
mod util;
mod worker;

pub(crate) use iter::SqlIter;

use zuqe_zapi_macros::zq_module;

// Register sqlite-vec extension at module load time
fn init_sqlite_vec() {
    unsafe {
        rusqlite::ffi::sqlite3_auto_extension(Some(std::mem::transmute(
            sqlite_vec::sqlite3_vec_init as *const (),
        )));
    }
}

#[zq_module(name = "sqlite", exports = [database::JSDatabase, transaction::JSTransaction, transaction::JSSavepoint])]
fn module_init() {
    init_sqlite_vec();
}
