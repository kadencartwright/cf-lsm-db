//! Iceberg schema → Arrow schema (with Parquet field ids), and Iceberg
//! single-value serialization for column bounds.
use std::collections::HashMap;
use std::sync::Arc;

use datafusion::arrow::array::{Array, ArrayRef, AsArray};
use datafusion::arrow::compute::{max, max_string, min, min_string};
use datafusion::arrow::datatypes::{DataType, Field, Int32Type, Int64Type, Schema, SchemaRef, TimeUnit, TimestampMicrosecondType};
use serde_json::Value;

#[derive(Clone, Copy, Debug, PartialEq)]
pub enum IceType {
    Int,
    Long,
    String,
    TimestampTz,
    Timestamp,
    Boolean,
    Double,
}

#[derive(Clone, Debug)]
pub struct IceField {
    pub id: i32,
    pub name: String,
    pub required: bool,
    pub ty: IceType,
}

pub fn parse(json: &str) -> Result<Vec<IceField>, String> {
    let v: Value = serde_json::from_str(json).map_err(|e| format!("schema json: {e}"))?;
    let fields = v.get("fields").and_then(|f| f.as_array()).ok_or("schema has no fields")?;
    fields
        .iter()
        .map(|f| {
            let ty = match f.get("type").and_then(|t| t.as_str()) {
                Some("int") => IceType::Int,
                Some("long") => IceType::Long,
                Some("string") => IceType::String,
                Some("timestamptz") => IceType::TimestampTz,
                Some("timestamp") => IceType::Timestamp,
                Some("boolean") => IceType::Boolean,
                Some("double") => IceType::Double,
                other => return Err(format!("unsupported Iceberg type {other:?}")),
            };
            Ok(IceField {
                id: f.get("id").and_then(|x| x.as_i64()).ok_or("field without id")? as i32,
                name: f.get("name").and_then(|x| x.as_str()).ok_or("field without name")?.to_string(),
                required: f.get("required").and_then(|x| x.as_bool()).unwrap_or(false),
                ty,
            })
        })
        .collect()
}

pub fn arrow_type(t: IceType) -> DataType {
    match t {
        IceType::Int => DataType::Int32,
        IceType::Long => DataType::Int64,
        IceType::String => DataType::Utf8,
        IceType::TimestampTz => DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
        IceType::Timestamp => DataType::Timestamp(TimeUnit::Microsecond, None),
        IceType::Boolean => DataType::Boolean,
        IceType::Double => DataType::Float64,
    }
}

/// Arrow schema whose fields carry `PARQUET:field_id` (written into the Parquet schema).
pub fn arrow_schema(fields: &[IceField]) -> SchemaRef {
    Arc::new(Schema::new(
        fields
            .iter()
            .map(|f| Field::new(&f.name, arrow_type(f.ty), !f.required).with_metadata(HashMap::from([("PARQUET:field_id".to_string(), f.id.to_string())])))
            .collect::<Vec<_>>(),
    ))
}

/// Running per-column metrics for one output file.
#[derive(Clone, Debug, Default)]
pub struct Acc {
    pub nulls: u64,
    pub lo: Option<Bound>,
    pub hi: Option<Bound>,
}

#[derive(Clone, Debug, PartialEq, PartialOrd)]
pub enum Bound {
    I32(i32),
    I64(i64),
    Str(String),
}

impl Acc {
    pub fn add(&mut self, ty: IceType, a: &ArrayRef) {
        self.nulls += a.null_count() as u64;
        let (lo, hi) = match ty {
            IceType::Int => {
                let x = a.as_primitive::<Int32Type>();
                (min(x).map(Bound::I32), max(x).map(Bound::I32))
            }
            IceType::Long => {
                let x = a.as_primitive::<Int64Type>();
                (min(x).map(Bound::I64), max(x).map(Bound::I64))
            }
            IceType::TimestampTz | IceType::Timestamp => {
                let x = a.as_primitive::<TimestampMicrosecondType>();
                (min(x).map(Bound::I64), max(x).map(Bound::I64))
            }
            IceType::String => {
                let x = a.as_string::<i32>();
                (min_string(x).map(|s| Bound::Str(s.to_string())), max_string(x).map(|s| Bound::Str(s.to_string())))
            }
            IceType::Boolean | IceType::Double => (None, None),
        };
        if let Some(l) = lo {
            if self.lo.as_ref().is_none_or(|c| l < *c) {
                self.lo = Some(l);
            }
        }
        if let Some(h) = hi {
            if self.hi.as_ref().is_none_or(|c| h > *c) {
                self.hi = Some(h);
            }
        }
    }
}

/// Iceberg single-value serialization. Strings longer than 16 bytes are omitted
/// (no truncated bounds), matching the TypeScript writer.
pub fn bound_bytes(b: &Option<Bound>) -> Option<Vec<u8>> {
    match b {
        Some(Bound::I32(v)) => Some(v.to_le_bytes().to_vec()),
        Some(Bound::I64(v)) => Some(v.to_le_bytes().to_vec()),
        Some(Bound::Str(s)) if s.len() <= 16 => Some(s.as_bytes().to_vec()),
        _ => None,
    }
}
