//! aike_sqlite — a zuqe native extension (zapi cdylib), module `sqlite`.
//!
//! High-performance SQLite module for aike as a Zapi native extension.
//! Provides SQLite3 access from JS/TS scripts with async-only operations.

mod database;
mod tx;
mod util;

use zuqe_zapi_macros::zq_module;

#[zq_module(name = "sqlite", exports = [database::ZqDatabase, tx::ZqTransaction, tx::ZqSavepoint])]
fn module_init() {}
