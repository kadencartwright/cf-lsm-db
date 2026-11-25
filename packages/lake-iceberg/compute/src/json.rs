//! JSON property extraction for event tables whose properties are a JSON
//! string column (as product-analytics events are):
//!
//!   json_str(json, key)  → the top-level value as text (strings unquoted; other
//!                          values as their JSON text; NULL when absent, null or invalid)
//!   json_num(json, key)  → the top-level value as DOUBLE (numbers, or strings that
//!                          parse as numbers; NULL otherwise)
//!
//! The PostHog/ClickHouse equivalents are JSONExtractString / JSONExtractFloat.
use std::sync::Arc;

use datafusion::arrow::array::{Array, ArrayRef, Float64Builder, StringArray, StringBuilder};
use datafusion::arrow::datatypes::DataType;
use datafusion::error::{DataFusionError, Result};
use datafusion::logical_expr::{create_udf, ColumnarValue, ScalarUDF, Volatility};
use serde_json::Value;

/// (json, key) argument arrays as strings, both expanded to the batch length.
fn string_args(args: &[ColumnarValue]) -> Result<(StringArray, StringArray)> {
    let arrays = ColumnarValue::values_to_arrays(args)?;
    let as_str = |a: &ArrayRef| -> Result<StringArray> {
        let c = datafusion::arrow::compute::cast(a, &DataType::Utf8)?;
        c.as_any().downcast_ref::<StringArray>().cloned().ok_or_else(|| DataFusionError::Internal("json_*: expected strings".into()))
    };
    Ok((as_str(&arrays[0])?, as_str(&arrays[1])?))
}

/// The top-level value under `key`, if the text is a JSON object containing it.
fn lookup(json: &str, key: &str) -> Option<Value> {
    match serde_json::from_str::<Value>(json) {
        Ok(Value::Object(mut m)) => m.remove(key).filter(|v| !v.is_null()),
        _ => None,
    }
}

fn json_str_impl(args: &[ColumnarValue]) -> Result<ColumnarValue> {
    let (json, key) = string_args(args)?;
    let mut b = StringBuilder::with_capacity(json.len(), json.len() * 8);
    for i in 0..json.len() {
        if json.is_null(i) || key.is_null(i) {
            b.append_null();
            continue;
        }
        match lookup(json.value(i), key.value(i)) {
            Some(Value::String(s)) => b.append_value(s),
            Some(v) => b.append_value(v.to_string()),
            None => b.append_null(),
        }
    }
    Ok(ColumnarValue::Array(Arc::new(b.finish())))
}

fn json_num_impl(args: &[ColumnarValue]) -> Result<ColumnarValue> {
    let (json, key) = string_args(args)?;
    let mut b = Float64Builder::with_capacity(json.len());
    for i in 0..json.len() {
        let v = if json.is_null(i) || key.is_null(i) { None } else { lookup(json.value(i), key.value(i)) };
        match v {
            Some(Value::Number(n)) => b.append_option(n.as_f64()),
            Some(Value::String(s)) => b.append_option(s.trim().parse::<f64>().ok()),
            _ => b.append_null(),
        }
    }
    Ok(ColumnarValue::Array(Arc::new(b.finish())))
}

pub fn json_str() -> ScalarUDF {
    create_udf("json_str", vec![DataType::Utf8, DataType::Utf8], DataType::Utf8, Volatility::Immutable, Arc::new(json_str_impl))
}

pub fn json_num() -> ScalarUDF {
    create_udf("json_num", vec![DataType::Utf8, DataType::Utf8], DataType::Float64, Volatility::Immutable, Arc::new(json_num_impl))
}
