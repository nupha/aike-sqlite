// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright (c) 2026 John Ray <996351336@qq.com>

use zuqe_zapi::*;

/// Convert a JS value to a rusqlite Value for binding.
pub(crate) fn jsvalue_to_sqlite_value(
    ctx: ZqCtx,
    val: ZqValue,
) -> Result<rusqlite::types::Value, ZqError> {
    match val.kind() {
        ZqValueType::Null | ZqValueType::Undefined => Ok(rusqlite::types::Value::Null),
        ZqValueType::Bool => Ok(rusqlite::types::Value::Integer(val.to_bool(ctx)? as i64)),
        ZqValueType::Number => {
            let n = val.to_f64(ctx)?;
            if n.fract() == 0.0 && n.abs() < i64::MAX as f64 {
                Ok(rusqlite::types::Value::Integer(n as i64))
            } else {
                Ok(rusqlite::types::Value::Real(n))
            }
        }
        ZqValueType::String => Ok(rusqlite::types::Value::Text(val.string_read_utf8(ctx)?)),
        ZqValueType::Object => {
            // Any binary buffer maps to a BLOB by its raw bytes: ArrayBuffer,
            // SharedArrayBuffer, DataView and every typed array. The kind check
            // is engine-level, so a spoofed `constructor.name` cannot lie.
            match val.get_buf_type(ctx)? {
                Some(_) => Ok(rusqlite::types::Value::Blob(val.buf_bytes(ctx)?)),
                None => {
                    // Check if it's a BigInt
                    let is_bigint = is_bigint(ctx, val)?;
                    if is_bigint {
                        let n = bigint_to_i64(ctx, val)?;
                        Ok(rusqlite::types::Value::Integer(n))
                    } else {
                        // Check if it's a regular Array (convert to JSON string)
                        let is_array = is_array(ctx, val)?;
                        if is_array {
                            let json_str = array_to_json_string(ctx, val)?;
                            Ok(rusqlite::types::Value::Text(json_str))
                        } else {
                            Err(ctx.throw_type("cannot convert object to SQLite value"))
                        }
                    }
                }
            }
        }
        _ => Err(ctx.throw_type("cannot convert value to SQLite type")),
    }
}

/// Convert multiple JS arguments to SQLite values for binding.
pub fn js_args_to_sqlite<'a>(
    ctx: ZqCtx<'a>,
    cc: &ZqCallInfo,
    start_idx: usize,
) -> Result<Vec<rusqlite::types::Value>, ZqError> {
    let mut values = Vec::new();
    for i in start_idx..cc.len() {
        let val = cc.arg(i);
        values.push(jsvalue_to_sqlite_value(ctx, val)?);
    }
    Ok(values)
}

/// Convert a rusqlite error into a message that preserves the SQLite result
/// code, e.g. `"code=19; UNIQUE constraint failed: t.id"`. The code prefix lets
/// `sqlite_error_to_zq` recover it on the JS side.
pub(crate) fn sqlite_err_msg(e: &rusqlite::Error) -> String {
    match e.sqlite_error_code() {
        Some(code) => {
            // XXX: `ffi::ErrorCode` is a fieldless enum, so `as i32` yields its
            // discriminant, not the SQLite code (ConstraintViolation prints as 16,
            // not 19). `sqlite_extended_error_code` holds the real one. Pre-existing;
            // it makes every code below fall through to TypeError. Needs its own fix.
            let n = code as i32;
            format!("code={n}; {e}")
        }
        None => e.to_string(),
    }
}

/// Recover a `ZqError` from a worker error message. If it carries a `code=N`
/// prefix, map SQLite result codes to the closest zq status:
///   25 (SQLITE_RANGE) / 19 (SQLITE_CONSTRAINT) / 8 (READONLY) / 21 (MISUSE) → RangeError
///   everything else → TypeError (agrees with the `type_error`-based field).
/// The full original message (including the `code=N;` prefix) is preserved so
/// SQLite codes stay visible to the caller.
pub(crate) fn throw_sqlite_error(ctx: ZqCtx, msg: String) -> ZqError {
    if let Some(rest) = msg.strip_prefix("code=") {
        if let Some((code_str, _)) = rest.split_once(';') {
            if let Ok(code) = code_str.trim().parse::<i32>() {
                match code {
                    25 | 19 | 8 | 21 => ctx.throw_range(&msg),
                    _ => ctx.throw_type(&msg),
                }
            } else {
                ctx.throw_type(&msg)
            }
        } else {
            ctx.throw_type(&msg)
        }
    } else {
        ctx.throw_type(&msg)
    }
}

/// Convert a rusqlite Value to a JS value.
pub(crate) fn sqlite_value_to_js_value<'a>(
    ctx: ZqCtx<'a>,
    val: &rusqlite::types::Value,
    safe_integers: bool,
) -> Result<ZqValue<'a>, ZqError> {
    match val {
        rusqlite::types::Value::Null => Ok(ZqValue::null()),
        rusqlite::types::Value::Integer(n) => {
            if safe_integers {
                // Return as BigInt when safeIntegers is true
                let n_str = n.to_string();
                bigint_from_str(ctx, &n_str)
            } else {
                Ok(ZqValue::number(*n as f64))
            }
        }
        rusqlite::types::Value::Real(n) => Ok(ZqValue::number(*n)),
        rusqlite::types::Value::Text(s) => ZqValue::new_string(ctx, s),
        rusqlite::types::Value::Blob(b) => ZqValue::new_buf(ctx, ZqBufKind::TypedArrayUint8, b),
    }
}

/// Copy the first `ncols` columns of `row` into owned rusqlite values.
///
/// A column whose `get_ref` fails is skipped rather than defaulted, so the
/// resulting vector is only as long as the columns that could be read.
pub(crate) fn row_values(row: &rusqlite::Row<'_>, ncols: usize) -> Vec<rusqlite::types::Value> {
    (0..ncols)
        .filter_map(|i| match row.get_ref(i) {
            Ok(rusqlite::types::ValueRef::Null) => Some(rusqlite::types::Value::Null),
            Ok(rusqlite::types::ValueRef::Integer(i)) => Some(rusqlite::types::Value::Integer(i)),
            Ok(rusqlite::types::ValueRef::Real(r)) => Some(rusqlite::types::Value::Real(r)),
            Ok(rusqlite::types::ValueRef::Text(s)) => Some(rusqlite::types::Value::Text(
                String::from_utf8_lossy(s).into_owned(),
            )),
            Ok(rusqlite::types::ValueRef::Blob(b)) => {
                Some(rusqlite::types::Value::Blob(b.to_vec()))
            }
            Err(_) => None,
        })
        .collect()
}

/// Build a JS row object from column names and owned column values.
pub(crate) fn build_row<'a>(
    cx: ZqCtx<'a>,
    column_names: &[String],
    values: &[rusqlite::types::Value],
    safe_integers: bool,
) -> Result<ZqValue<'a>, ZqError> {
    let obj = ZqValue::new_object(cx)?;
    for (i, val) in values.iter().enumerate() {
        let col_name = column_names.get(i).map(|s| s.as_str()).unwrap_or("col");
        obj.set_property_str(
            cx,
            col_name,
            sqlite_value_to_js_value(cx, val, safe_integers)?,
        )?;
    }
    Ok(obj)
}

// ── Helper functions for type checking ──

/// Check if a JS value is a BigInt.
fn is_bigint(cx: ZqCtx<'_>, val: ZqValue<'_>) -> Result<bool, ZqError> {
    // Check constructor name
    let constructor = val.get_property_str(cx, "constructor")?;
    if constructor.is_undefined() {
        return Ok(false);
    }
    let name = constructor.get_property_str(cx, "name")?;
    if name.is_undefined() {
        return Ok(false);
    }
    let name_str = name.string_read_utf8(cx)?;
    Ok(name_str == "BigInt")
}

/// Check if a JS value is an Array.
fn is_array(cx: ZqCtx<'_>, val: ZqValue<'_>) -> Result<bool, ZqError> {
    let array = cx.get_global_str("Array")?;
    let result = array.invoke_str(cx, "isArray", &[val])?;
    result.to_bool(cx)
}

/// Convert a JS array to a JSON string for SQLite TEXT storage.
fn array_to_json_string(ctx: ZqCtx<'_>, val: ZqValue<'_>) -> Result<String, ZqError> {
    let json = ctx.get_global_str("JSON")?;
    let result = json.invoke_str(ctx, "stringify", &[val])?;
    result.string_read_utf8(ctx)
}

/// Convert BigInt to i64.
fn bigint_to_i64(ctx: ZqCtx<'_>, val: ZqValue<'_>) -> Result<i64, ZqError> {
    let s = val.to_jsstring(ctx)?.string_read_utf8(ctx)?;
    s.parse::<i64>()
        .map_err(|_| ctx.throw_range("BigInt value out of i64 range"))
}

/// Create BigInt from string.
fn bigint_from_str<'a>(cx: ZqCtx<'a>, s: &str) -> Result<ZqValue<'a>, ZqError> {
    let bigint = cx.get_global_str("BigInt")?;
    let s = ZqValue::new_string(cx, s)?;
    cx.call_function(bigint, ZqValue::undefined(), std::slice::from_ref(&s))
}

/// Convert a result row to a Changes-like object.
pub fn build_changes<'a>(
    cx: ZqCtx<'a>,
    changes: usize,
    last_insert_rowid: i64,
    safe_integers: bool,
) -> Result<ZqValue<'a>, ZqError> {
    let obj = ZqValue::new_object(cx)?;
    obj.set_property_str(cx, "changes", ZqValue::int32(changes as i32))?;

    if safe_integers {
        let rowid_str = last_insert_rowid.to_string();
        let rowid = bigint_from_str(cx, &rowid_str)?;
        obj.set_property_str(cx, "lastInsertRowid", rowid)?;
    } else {
        obj.set_property_str(
            cx,
            "lastInsertRowid",
            ZqValue::number(last_insert_rowid as f64),
        )?;
    }

    Ok(obj)
}
