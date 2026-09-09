// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright (c) 2025-2026 John Ray <996351336@qq.com>

use zuqe_zapi::*;

/// Convert a JS value to a rusqlite Value for binding.
pub fn js_to_sqlite_value(cx: ZqCtx, val: ZqValue) -> Result<rusqlite::types::Value, ZqError> {
    match val.type_of(cx)? {
        ZqType::Null | ZqType::Undefined => Ok(rusqlite::types::Value::Null),
        ZqType::Bool => Ok(rusqlite::types::Value::Integer(val.as_bool(cx)? as i64)),
        ZqType::Number => {
            let n = val.as_f64(cx)?;
            if n.fract() == 0.0 && n.abs() < i64::MAX as f64 {
                Ok(rusqlite::types::Value::Integer(n as i64))
            } else {
                Ok(rusqlite::types::Value::Real(n))
            }
        }
        ZqType::String => Ok(rusqlite::types::Value::Text(val.as_string(cx)?)),
        ZqType::Object => {
            // Check if it's a Uint8Array (BLOB)
            let is_uint8_array = is_uint8_array(cx, val)?;
            if is_uint8_array {
                let bytes = uint8_array_to_bytes(cx, val)?;
                Ok(rusqlite::types::Value::Blob(bytes))
            } else {
                // Check if it's a BigInt
                let is_bigint = is_bigint(cx, val)?;
                if is_bigint {
                    let n = bigint_to_i64(cx, val)?;
                    Ok(rusqlite::types::Value::Integer(n))
                } else {
                    Err(ZqError::type_error("cannot convert object to SQLite value"))
                }
            }
        }
        _ => Err(ZqError::type_error("cannot convert value to SQLite type")),
    }
}

/// Convert multiple JS arguments to SQLite values for binding.
pub fn js_args_to_sqlite<'a>(
    cx: ZqCtx<'a>,
    cc: &ZqCallInfo<'a>,
    start_idx: usize,
) -> Result<Vec<rusqlite::types::Value>, ZqError> {
    let mut values = Vec::new();
    for i in start_idx..cc.len() {
        let val = cc.arg(cx, i);
        values.push(js_to_sqlite_value(cx, val)?);
    }
    Ok(values)
}

/// Convert a rusqlite error into a message that preserves the SQLite result
/// code, e.g. `"code=19; UNIQUE constraint failed: t.id"`. The code prefix lets
/// `sqlite_error_to_zq` recover it on the JS side.
pub fn sqlite_err_msg(e: &rusqlite::Error) -> String {
    match e.sqlite_error_code() {
        Some(code) => {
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
pub fn sqlite_error_to_zq(msg: String) -> ZqError {
    if let Some(rest) = msg.strip_prefix("code=") {
        if let Some((code_str, _)) = rest.split_once(';') {
            if let Ok(code) = code_str.trim().parse::<i32>() {
                match code {
                    25 | 19 | 8 | 21 => ZqError::range_error(&msg),
                    _ => ZqError::type_error(&msg),
                }
            } else {
                ZqError::type_error(&msg)
            }
        } else {
            ZqError::type_error(&msg)
        }
    } else {
        ZqError::type_error(&msg)
    }
}

/// Convert a rusqlite Value to a JS value.
pub fn sqlite_value_to_js<'a>(
    cx: ZqCtx<'a>,
    val: &rusqlite::types::Value,
    safe_integers: bool,
) -> Result<ZqValue<'a>, ZqError> {
    match val {
        rusqlite::types::Value::Null => Ok(cx.null()),
        rusqlite::types::Value::Integer(n) => {
            if safe_integers {
                // Return as BigInt when safeIntegers is true
                let n_str = n.to_string();
                bigint_from_str(cx, &n_str)
            } else {
                Ok(cx.number(*n as f64))
            }
        }
        rusqlite::types::Value::Real(n) => Ok(cx.number(*n)),
        rusqlite::types::Value::Text(s) => Ok(cx.string(s)),
        rusqlite::types::Value::Blob(b) => {
            let arr = bytes_to_uint8_array(cx, b)?;
            Ok(arr)
        }
    }
}

/// Convert a rusqlite Row to a JS object with named properties.
pub fn sqlite_row_to_js<'a>(
    cx: ZqCtx<'a>,
    stmt: &rusqlite::Statement<'_>,
    row: &rusqlite::Row<'_>,
    safe_integers: bool,
) -> Result<ZqValue<'a>, ZqError> {
    let obj = cx.object();
    let column_count = stmt.column_count();
    for i in 0..column_count {
        let col_name = stmt
            .column_name(i)
            .map_err(|e| ZqError::type_error(&e.to_string()))?;
        let val: rusqlite::types::Value = row
            .get(i)
            .map_err(|e| ZqError::type_error(&e.to_string()))?;
        let js_val = sqlite_value_to_js(cx, &val, safe_integers)?;
        obj.set(cx, col_name, js_val)?;
    }
    Ok(obj)
}

// ── Helper functions for type checking ──

/// Check if a JS value is a Uint8Array.
fn is_uint8_array(cx: ZqCtx<'_>, val: ZqValue<'_>) -> Result<bool, ZqError> {
    // Check constructor name
    let constructor = val.get(cx, "constructor")?;
    if constructor.is_undefined() {
        return Ok(false);
    }
    let name = constructor.get(cx, "name")?;
    if name.is_undefined() {
        return Ok(false);
    }
    let name_str = name.as_string(cx)?;
    Ok(name_str == "Uint8Array")
}

/// Check if a JS value is a BigInt.
fn is_bigint(cx: ZqCtx<'_>, val: ZqValue<'_>) -> Result<bool, ZqError> {
    // Check constructor name
    let constructor = val.get(cx, "constructor")?;
    if constructor.is_undefined() {
        return Ok(false);
    }
    let name = constructor.get(cx, "name")?;
    if name.is_undefined() {
        return Ok(false);
    }
    let name_str = name.as_string(cx)?;
    Ok(name_str == "BigInt")
}

/// Check if val is an instance of constructor.
fn is_instance_of(
    cx: ZqCtx<'_>,
    val: ZqValue<'_>,
    constructor: ZqValue<'_>,
) -> Result<bool, ZqError> {
    // Use instanceof operator
    let result = cx.call_function(
        cx.get_global("Function")?
            .get(cx, "prototype")?
            .get(cx, "isPrototypeOf")?,
        constructor,
        &[val],
    )?;
    result.as_bool(cx)
}

/// Convert Uint8Array to Vec<u8>.
pub fn uint8_array_to_bytes(cx: ZqCtx<'_>, val: ZqValue<'_>) -> Result<Vec<u8>, ZqError> {
    let len = val.get(cx, "length")?.as_f64(cx)? as usize;
    let mut bytes = Vec::with_capacity(len);
    for i in 0..len {
        let key = cx.number(i as f64);
        let byte = val.get(cx, key)?.as_f64(cx)? as u8;
        bytes.push(byte);
    }
    Ok(bytes)
}

/// Convert Vec<u8> to Uint8Array.
fn bytes_to_uint8_array<'a>(cx: ZqCtx<'a>, bytes: &[u8]) -> Result<ZqValue<'a>, ZqError> {
    let uint8_array = cx.get_global("Uint8Array")?;
    let arr = cx.array(&[]);
    for &byte in bytes {
        let _ = arr.array_push(cx, cx.number(byte as f64));
    }
    cx.call_constructor(uint8_array, &[arr])
}

/// Convert BigInt to i64.
fn bigint_to_i64(cx: ZqCtx<'_>, val: ZqValue<'_>) -> Result<i64, ZqError> {
    // Use the BigInt.toString() method to convert to string
    let bigint = cx.get_global("BigInt")?;
    let to_string = val.get(cx, "toString")?;
    let s_val = cx.call_function(to_string, val, &[])?;
    let s = s_val.as_string(cx)?;
    s.parse::<i64>()
        .map_err(|_| ZqError::range_error("BigInt value out of i64 range"))
}

/// Create BigInt from string.
fn bigint_from_str<'a>(cx: ZqCtx<'a>, s: &str) -> Result<ZqValue<'a>, ZqError> {
    let bigint = cx.get_global("BigInt")?;
    cx.call_function(bigint, cx.undefined(), &[cx.string(s)])
}

/// Convert a result row to a Changes-like object.
pub fn build_changes<'a>(
    cx: ZqCtx<'a>,
    changes: usize,
    last_insert_rowid: i64,
    safe_integers: bool,
) -> Result<ZqValue<'a>, ZqError> {
    let obj = cx.object();
    obj.set(cx, "changes", cx.number(changes as f64))?;
    if safe_integers {
        let rowid_str = last_insert_rowid.to_string();
        let rowid = bigint_from_str(cx, &rowid_str)?;
        obj.set(cx, "lastInsertRowid", rowid)?;
    } else {
        obj.set(cx, "lastInsertRowid", cx.number(last_insert_rowid as f64))?;
    }
    Ok(obj)
}
