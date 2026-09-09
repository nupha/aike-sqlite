// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright (c) 2025-2026 John Ray <996351336@qq.com>

mod database;
mod iter;
mod transaction;
mod util;

pub(crate) use iter::SqlIter;

use zuqe_zapi_macros::zq_module;

#[zq_module(name = "sqlite", exports = [database::JSDatabase, transaction::JSTransaction, transaction::JSSavepoint])]
fn module_init() {}
