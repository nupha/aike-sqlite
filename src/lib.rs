// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright (c) 2026 John Ray <996351336@qq.com>

mod database;
mod iter;
mod transaction;
mod util;
mod worker;

pub(crate) use iter::SqlIter;

use std::ffi::{c_char, c_int};

use zuqe_zapi::macros::zq_module;

/// The signature SQLite actually calls an auto-extension init with, per
/// `rusqlite::auto_extension::RawAutoExtension`.
///
/// `sqlite_vec` declares `sqlite3_vec_init` as a bare `extern "C" fn()` — its C
/// source is written against the C API and the crate exposes only the symbol —
/// so the arguments have to be named here for the conversion below to be a
/// declared one rather than an anonymous `transmute`.
type AutoExtensionInit = unsafe extern "C" fn(
    db: *mut rusqlite::ffi::sqlite3,
    pz_err_msg: *mut *mut c_char,
    api: *const rusqlite::ffi::sqlite3_api_routines,
) -> c_int;

// Register sqlite-vec extension at module load time.
//
// Referencing `sqlite_vec::sqlite3_vec_init` is what makes the linker pull the
// crate's `libsqlite_vec0.a` from the archive. Declaring the symbol locally
// instead still compiles — a cdylib tolerates undefined symbols — but leaves it
// unresolved and the module fails at dlopen.
fn init_sqlite_vec() {
    unsafe {
        rusqlite::ffi::sqlite3_auto_extension(Some(std::mem::transmute::<
            *const (),
            AutoExtensionInit,
        >(
            sqlite_vec::sqlite3_vec_init as *const ()
        )));
    }
}

#[zq_module(name = "sqlite", exports = [database::JSDatabase, transaction::JSTransaction, transaction::JSSavepoint])]
fn module_init() {
    init_sqlite_vec();
}
