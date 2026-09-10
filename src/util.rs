// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright (c) 2025-2026 John Ray <996351336@qq.com>

use zuqe_zapi::*;

/// Convert a JS value to a rusqlite Value for binding.
pub(crate) fn jsvalue_to_sqlite_value(
    ctx: ZqCtx,
    val: ZqValue,
) -> Result<rusqlite::types::Value, ZqError> {
    match val.value_type() {
        ZqValueType::Null | ZqValueType::Undefined => Ok(rusqlite::types::Value::Null),
        ZqValueType::Bool => Ok(rusqlite::types::Value::Integer(val.as_bool(ctx)? as i64)),
        ZqValueType::Number => {
            let n = val.as_f64(ctx)?;
            if n.fract() == 0.0 && n.abs() < i64::MAX as f64 {
                Ok(rusqlite::types::Value::Integer(n as i64))
            } else {
                Ok(rusqlite::types::Value::Real(n))
            }
        }
        ZqValueType::String => Ok(rusqlite::types::Value::Text(val.as_string(ctx)?)),
        ZqValueType::Object => {
            // Check if it's a Uint8Array (BLOB)
            let is_uint8_array = is_uint8_array(ctx, val)?;
            if is_uint8_array {
                let bytes = uint8_array_to_bytes(ctx, val)?;
                Ok(rusqlite::types::Value::Blob(bytes))
            } else {
                // Check if it's a Float32Array (for sqlite-vec)
                let is_float32_array = is_float32_array(ctx, val)?;
                if is_float32_array {
                    let bytes = float32_array_to_bytes(ctx, val)?;
                    Ok(rusqlite::types::Value::Blob(bytes))
                } else {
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
                            Err(ctx
                                .throw(ZqErrorType::Type, "cannot convert object to SQLite value"))
                        }
                    }
                }
            }
        }
        _ => Err(ctx.throw(ZqErrorType::Type, "cannot convert value to SQLite type")),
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
                    25 | 19 | 8 | 21 => ctx.throw(ZqErrorType::Range, &msg),
                    _ => ctx.throw(ZqErrorType::Type, &msg),
                }
            } else {
                ctx.throw(ZqErrorType::Type, &msg)
            }
        } else {
            ctx.throw(ZqErrorType::Type, &msg)
        }
    } else {
        ctx.throw(ZqErrorType::Type, &msg)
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
        rusqlite::types::Value::Text(s) => ctx.new_string(s),
        rusqlite::types::Value::Blob(b) => {
            let arr = bytes_to_uint8_array(ctx, b)?;
            Ok(arr)
        }
    }
}

// ── Helper functions for type checking ──

/// Check if a JS value is a Uint8Array.
fn is_uint8_array(cx: ZqCtx<'_>, val: ZqValue<'_>) -> Result<bool, ZqError> {
    // Check constructor name
    let constructor = val.get_str(cx, "constructor")?;
    if constructor.is_undefined() {
        return Ok(false);
    }
    let name = constructor.get_str(cx, "name")?;
    if name.is_undefined() {
        return Ok(false);
    }
    let name_str = name.as_string(cx)?;
    Ok(name_str == "Uint8Array")
}

/// Check if a JS value is a Float32Array.
fn is_float32_array(cx: ZqCtx<'_>, val: ZqValue<'_>) -> Result<bool, ZqError> {
    let constructor = val.get_str(cx, "constructor")?;
    if constructor.is_undefined() {
        return Ok(false);
    }
    let name = constructor.get_str(cx, "name")?;
    if name.is_undefined() {
        return Ok(false);
    }
    let name_str = name.as_string(cx)?;
    Ok(name_str == "Float32Array")
}

/// Check if a JS value is a BigInt.
fn is_bigint(cx: ZqCtx<'_>, val: ZqValue<'_>) -> Result<bool, ZqError> {
    // Check constructor name
    let constructor = val.get_str(cx, "constructor")?;
    if constructor.is_undefined() {
        return Ok(false);
    }
    let name = constructor.get_str(cx, "name")?;
    if name.is_undefined() {
        return Ok(false);
    }
    let name_str = name.as_string(cx)?;
    Ok(name_str == "BigInt")
}

/// Convert Uint8Array to Vec<u8>.
pub fn uint8_array_to_bytes(cx: ZqCtx, val: ZqValue) -> Result<Vec<u8>, ZqError> {
    let len = val.get_length_prop(cx)?;
    let mut bytes = Vec::with_capacity(len);
    for i in 0..len {
        let byte = val.get(cx, i as i64)?.as_f64(cx)? as u8;
        bytes.push(byte);
    }
    Ok(bytes)
}

/// Convert Float32Array to Vec<u8> (raw bytes for sqlite-vec).
fn float32_array_to_bytes(cx: ZqCtx, val: ZqValue) -> Result<Vec<u8>, ZqError> {
    let len = val.get_length_prop(cx)?;
    let mut bytes = Vec::with_capacity(len * 4);
    for i in 0..len {
        let f = val.get(cx, i as i64)?.as_f64(cx)? as f32;
        bytes.extend_from_slice(&f.to_le_bytes());
    }
    Ok(bytes)
}

/// Check if a JS value is an Array.
fn is_array(cx: ZqCtx<'_>, val: ZqValue<'_>) -> Result<bool, ZqError> {
    let array = cx.get_global("Array")?;
    let is_array_fn = array.get_str(cx, "isArray")?;
    let result = cx.call_function(is_array_fn, array, &[val])?;
    result.as_bool(cx)
}

/// Convert a JS array to a JSON string for SQLite TEXT storage.
fn array_to_json_string(cx: ZqCtx<'_>, val: ZqValue<'_>) -> Result<String, ZqError> {
    let json = cx.get_global("JSON")?;
    let stringify = json.get_str(cx, "stringify")?;
    let result = cx.call_function(stringify, json, &[val])?;
    result.as_string(cx)
}

/// Convert Vec<u8> to Uint8Array.
fn bytes_to_uint8_array<'a>(cx: ZqCtx<'a>, bytes: &[u8]) -> Result<ZqValue<'a>, ZqError> {
    let uint8_array = cx.get_global("Uint8Array")?;
    let arr = cx.new_array(&[])?;
    for &byte in bytes {
        let _ = arr.array_push(cx, ZqValue::number(byte as f64));
    }
    cx.call_constructor(uint8_array, &[arr])
}

/// Convert BigInt to i64.
fn bigint_to_i64(ctx: ZqCtx<'_>, val: ZqValue<'_>) -> Result<i64, ZqError> {
    let to_string = val.get_str(ctx, "toString")?;
    let s_val = ctx.call_function(to_string, val, &[])?;
    let s = s_val.as_string(ctx)?;
    s.parse::<i64>()
        .map_err(|_| ctx.throw(ZqErrorType::Range, "BigInt value out of i64 range"))
}

/// Create BigInt from string.
fn bigint_from_str<'a>(cx: ZqCtx<'a>, s: &str) -> Result<ZqValue<'a>, ZqError> {
    let bigint = cx.get_global("BigInt")?;
    let s = cx.new_string(s)?;
    cx.call_function(bigint, ZqValue::undefined(), std::slice::from_ref(&s))
}

/// Convert a result row to a Changes-like object.
pub fn build_changes<'a>(
    cx: ZqCtx<'a>,
    changes: usize,
    last_insert_rowid: i64,
    safe_integers: bool,
) -> Result<ZqValue<'a>, ZqError> {
    let obj = cx.new_object()?;
    obj.set_str(cx, "changes", ZqValue::number(changes as f64))?;

    if safe_integers {
        let rowid_str = last_insert_rowid.to_string();
        let rowid = bigint_from_str(cx, &rowid_str)?;
        obj.set_str(cx, "lastInsertRowid", rowid)?;
    } else {
        obj.set_str(
            cx,
            "lastInsertRowid",
            ZqValue::number(last_insert_rowid as f64),
        )?;
    }

    Ok(obj)
}
