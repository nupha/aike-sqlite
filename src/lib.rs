// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright (c) 2025-2026 John Ray <996351336@qq.com>

mod database;
mod tx;
mod util;

use zuqe_zapi_macros::zq_module;

#[zq_module(name = "sqlite", exports = [database::JSDatabase, database::JSQueryIterator, tx::JSTransaction, tx::JSSavepoint])]
fn module_init() {}
