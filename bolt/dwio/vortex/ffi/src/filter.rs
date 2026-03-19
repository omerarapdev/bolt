// Copyright (c) ByteDance Ltd. and/or its affiliates.
// SPDX-License-Identifier: Apache-2.0

//! Deserializes Bolt's binary filter protocol into Vortex Expression trees.
//!
//! Binary protocol format:
//!   Message = [num_filters: u32] [Filter]*
//!   Filter  = [field_index: u32] [tag: u8] [payload...]
//!
//! Tags:
//!   0x01 IsNull          - no payload
//!   0x02 IsNotNull       - no payload
//!   0x03 BigintRange     - [lower: i64] [upper: i64] [lower_unbounded: u8] [upper_unbounded: u8]
//!   0x04 DoubleRange     - [lower: f64] [upper: f64] [lower_unbounded: u8] [upper_unbounded: u8]
//!   0x05 BytesRange      - [lower_len: u32] [lower: bytes] [upper_len: u32] [upper: bytes]
//!   0x06 BigintValues    - [count: u32] [values: i64*]
//!   0x07 BytesValues     - [count: u32] [len: u32, bytes]*
//!   0x08 Conjunction     - [count: u32] [Filter]*
//!   0x09 Disjunction     - [count: u32] [Filter]*

use std::io::{Cursor, Read};

use arrow::datatypes::SchemaRef;
use vortex_array::expr::{self, Expression};

/// Error type for filter deserialization.
#[derive(Debug)]
pub struct FilterError(pub String);

impl std::fmt::Display for FilterError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "FilterError: {}", self.0)
    }
}

impl std::error::Error for FilterError {}

impl From<std::io::Error> for FilterError {
    fn from(e: std::io::Error) -> Self {
        FilterError(format!("IO error: {e}"))
    }
}

// Tag constants matching the C++ FilterSerializer.
const TAG_IS_NULL: u8 = 0x01;
const TAG_IS_NOT_NULL: u8 = 0x02;
const TAG_BIGINT_RANGE: u8 = 0x03;
const TAG_DOUBLE_RANGE: u8 = 0x04;
const TAG_BYTES_RANGE: u8 = 0x05;
const TAG_BIGINT_VALUES: u8 = 0x06;
const TAG_BYTES_VALUES: u8 = 0x07;
const TAG_CONJUNCTION: u8 = 0x08;
const TAG_DISJUNCTION: u8 = 0x09;

fn read_u8(cursor: &mut Cursor<&[u8]>) -> Result<u8, FilterError> {
    let mut buf = [0u8; 1];
    cursor.read_exact(&mut buf)?;
    Ok(buf[0])
}

fn read_u32(cursor: &mut Cursor<&[u8]>) -> Result<u32, FilterError> {
    let mut buf = [0u8; 4];
    cursor.read_exact(&mut buf)?;
    Ok(u32::from_le_bytes(buf))
}

fn read_i64(cursor: &mut Cursor<&[u8]>) -> Result<i64, FilterError> {
    let mut buf = [0u8; 8];
    cursor.read_exact(&mut buf)?;
    Ok(i64::from_le_bytes(buf))
}

fn read_f64(cursor: &mut Cursor<&[u8]>) -> Result<f64, FilterError> {
    let mut buf = [0u8; 8];
    cursor.read_exact(&mut buf)?;
    Ok(f64::from_le_bytes(buf))
}

fn read_bytes(cursor: &mut Cursor<&[u8]>) -> Result<Vec<u8>, FilterError> {
    let len = read_u32(cursor)? as usize;
    let mut buf = vec![0u8; len];
    cursor.read_exact(&mut buf)?;
    Ok(buf)
}

/// Get the field name from the schema by index.
fn field_name(schema: &SchemaRef, idx: u32) -> Result<String, FilterError> {
    let field = schema.field(idx as usize);
    Ok(field.name().clone())
}

/// Deserialize a single filter from the cursor.
fn deserialize_single_filter(
    cursor: &mut Cursor<&[u8]>,
    schema: &SchemaRef,
) -> Result<Expression, FilterError> {
    let field_idx = read_u32(cursor)?;
    let tag = read_u8(cursor)?;

    match tag {
        TAG_IS_NULL => {
            let name = field_name(schema, field_idx)?;
            Ok(expr::is_null(expr::col(name.clone())))
        }
        TAG_IS_NOT_NULL => {
            let name = field_name(schema, field_idx)?;
            // NOT(IS_NULL(col))
            Ok(expr::not(expr::is_null(expr::col(name.clone()))))
        }
        TAG_BIGINT_RANGE => {
            let lower = read_i64(cursor)?;
            let upper = read_i64(cursor)?;
            let lower_unbounded = read_u8(cursor)? != 0;
            let upper_unbounded = read_u8(cursor)? != 0;
            let name = field_name(schema, field_idx)?;
            let col = expr::col(name.clone());

            match (lower_unbounded, upper_unbounded) {
                (true, true) => {
                    // No bounds — this shouldn't normally happen but accept it.
                    Ok(expr::lit(true))
                }
                (true, false) => Ok(expr::lt_eq(col, expr::lit(upper))),
                (false, true) => Ok(expr::gt_eq(col, expr::lit(lower))),
                (false, false) => Ok(expr::and(
                    expr::gt_eq(col.clone(), expr::lit(lower)),
                    expr::lt_eq(col, expr::lit(upper)),
                )),
            }
        }
        TAG_DOUBLE_RANGE => {
            let lower = read_f64(cursor)?;
            let upper = read_f64(cursor)?;
            let lower_unbounded = read_u8(cursor)? != 0;
            let upper_unbounded = read_u8(cursor)? != 0;
            let name = field_name(schema, field_idx)?;
            let col = expr::col(name.clone());

            match (lower_unbounded, upper_unbounded) {
                (true, true) => Ok(expr::lit(true)),
                (true, false) => Ok(expr::lt_eq(col, expr::lit(upper))),
                (false, true) => Ok(expr::gt_eq(col, expr::lit(lower))),
                (false, false) => Ok(expr::and(
                    expr::gt_eq(col.clone(), expr::lit(lower)),
                    expr::lt_eq(col, expr::lit(upper)),
                )),
            }
        }
        TAG_BYTES_RANGE => {
            let lower = read_bytes(cursor)?;
            let upper = read_bytes(cursor)?;
            let name = field_name(schema, field_idx)?;
            let col = expr::col(name.clone());

            let lower_str = String::from_utf8_lossy(&lower).to_string();
            let upper_str = String::from_utf8_lossy(&upper).to_string();

            if lower.is_empty() && upper.is_empty() {
                Ok(expr::lit(true))
            } else if lower.is_empty() {
                Ok(expr::lt_eq(col, expr::lit(upper_str)))
            } else if upper.is_empty() {
                Ok(expr::gt_eq(col, expr::lit(lower_str)))
            } else {
                Ok(expr::and(
                    expr::gt_eq(col.clone(), expr::lit(lower_str)),
                    expr::lt_eq(col, expr::lit(upper_str)),
                ))
            }
        }
        TAG_BIGINT_VALUES => {
            let count = read_u32(cursor)?;
            let name = field_name(schema, field_idx)?;
            let col = expr::col(name.clone());

            let mut exprs: Vec<Expression> = Vec::with_capacity(count as usize);
            for _ in 0..count {
                let val = read_i64(cursor)?;
                exprs.push(expr::eq(col.clone(), expr::lit(val)));
            }

            if exprs.is_empty() {
                Ok(expr::lit(false))
            } else {
                let mut result = exprs.remove(0);
                for e in exprs {
                    result = expr::or(result, e);
                }
                Ok(result)
            }
        }
        TAG_BYTES_VALUES => {
            let count = read_u32(cursor)?;
            let name = field_name(schema, field_idx)?;
            let col = expr::col(name.clone());

            let mut exprs: Vec<Expression> = Vec::with_capacity(count as usize);
            for _ in 0..count {
                let val = read_bytes(cursor)?;
                let val_str = String::from_utf8_lossy(&val).to_string();
                exprs.push(expr::eq(col.clone(), expr::lit(val_str)));
            }

            if exprs.is_empty() {
                Ok(expr::lit(false))
            } else {
                let mut result = exprs.remove(0);
                for e in exprs {
                    result = expr::or(result, e);
                }
                Ok(result)
            }
        }
        TAG_CONJUNCTION => {
            let count = read_u32(cursor)?;
            let mut children = Vec::with_capacity(count as usize);
            for _ in 0..count {
                children.push(deserialize_single_filter(cursor, schema)?);
            }
            if children.is_empty() {
                Ok(expr::lit(true))
            } else {
                let mut result = children.remove(0);
                for c in children {
                    result = expr::and(result, c);
                }
                Ok(result)
            }
        }
        TAG_DISJUNCTION => {
            let count = read_u32(cursor)?;
            let mut children = Vec::with_capacity(count as usize);
            for _ in 0..count {
                children.push(deserialize_single_filter(cursor, schema)?);
            }
            if children.is_empty() {
                Ok(expr::lit(false))
            } else {
                let mut result = children.remove(0);
                for c in children {
                    result = expr::or(result, c);
                }
                Ok(result)
            }
        }
        unknown => Err(FilterError(format!("Unknown filter tag: 0x{:02x}", unknown))),
    }
}

/// Deserialize a complete filter message from the binary protocol.
///
/// Returns `Ok(None)` if the message contains no filters.
/// Returns `Ok(Some(expr))` with the combined AND expression of all filters.
pub fn deserialize_filter(
    data: &[u8],
    schema: &SchemaRef,
) -> Result<Option<Expression>, FilterError> {
    let mut cursor = Cursor::new(data);
    let num_filters = read_u32(&mut cursor)?;

    if num_filters == 0 {
        return Ok(None);
    }

    let mut filters = Vec::with_capacity(num_filters as usize);
    for _ in 0..num_filters {
        filters.push(deserialize_single_filter(&mut cursor, schema)?);
    }

    let mut result = filters.remove(0);
    for f in filters {
        result = expr::and(result, f);
    }

    Ok(Some(result))
}
