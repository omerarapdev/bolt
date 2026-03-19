// Copyright (c) ByteDance Ltd. and/or its affiliates.
// SPDX-License-Identifier: Apache-2.0

//! Vortex FFI bridge for Bolt query engine.
//!
//! Provides C-compatible functions for reading and writing Vortex files,
//! bridging between Bolt's C++ reader/writer interfaces and Vortex's Rust API.
//! Data is exchanged via the Arrow C Data Interface for zero-copy transfers.

mod filter;
mod writer;

use std::cell::RefCell;
use std::sync::Arc;

use arrow::array::{Array, RecordBatch};
use arrow::ffi::{to_ffi, FFI_ArrowArray, FFI_ArrowSchema};
use bytes::Bytes;
use vortex::VortexSessionDefault;
use vortex_file::OpenOptionsSessionExt;
use vortex_io::runtime::BlockingRuntime;
use vortex_io::runtime::tokio::TokioRuntime;
use vortex_io::session::RuntimeSessionExt;
use vortex_session::VortexSession;

// Thread-local storage for the last error message.
thread_local! {
    static LAST_ERROR: RefCell<Option<String>> = RefCell::new(None);
}

fn set_error(msg: String) {
    LAST_ERROR.with(|e| *e.borrow_mut() = Some(msg));
}

fn clear_error() {
    LAST_ERROR.with(|e| *e.borrow_mut() = None);
}

/// Opaque file reader handle.
pub struct VortexFileReader {
    runtime: tokio::runtime::Runtime,
    /// Keep the TokioRuntime alive so the session's Handle remains valid.
    _tokio_rt: TokioRuntime,
    session: VortexSession,
    data: Bytes,
    num_rows: u64,
    /// Cached Arrow schema exported from the Vortex file schema.
    schema: arrow::datatypes::SchemaRef,
}

/// Opaque scan iterator handle.
pub struct VortexScanIterator {
    batches: Vec<RecordBatch>,
    current: usize,
}

// Re-export writer handle from writer module.
pub use writer::VortexFileWriter;

// ---------- Reader API ----------

#[no_mangle]
pub unsafe extern "C" fn vortex_reader_open(
    data: *const u8,
    len: u64,
    err: *mut i32,
) -> *mut VortexFileReader {
    clear_error();

    if data.is_null() || len == 0 {
        set_error("vortex_reader_open: null or empty data".to_string());
        if !err.is_null() {
            *err = 1;
        }
        return std::ptr::null_mut();
    }

    let slice = std::slice::from_raw_parts(data, len as usize);
    let bytes = Bytes::copy_from_slice(slice);

    // Create a tokio runtime for async operations (scanning).
    let rt = match tokio::runtime::Runtime::new() {
        Ok(rt) => rt,
        Err(e) => {
            set_error(format!("Failed to create tokio runtime: {e}"));
            if !err.is_null() {
                *err = 4;
            }
            return std::ptr::null_mut();
        }
    };

    let tokio_rt = TokioRuntime::new(rt.handle().clone());
    let session = VortexSession::default().with_handle(tokio_rt.handle());

    // Open the Vortex file from in-memory buffer (synchronous).
    let result = session
        .open_options()
        .open_buffer(bytes.clone());

    match result {
        Ok(file) => {
            let num_rows = file.row_count();
            let dtype = file.dtype().clone();

            // Convert Vortex DType to Arrow Schema.
            let arrow_schema = match dtype.to_arrow_schema() {
                Ok(schema) => Arc::new(schema),
                Err(_) => {
                    // If it's not a struct type, try to make a single-field schema.
                    match dtype.to_arrow_dtype() {
                        Ok(arrow_dt) => {
                            let fields = match arrow_dt {
                                arrow::datatypes::DataType::Struct(fields) => fields,
                                _ => arrow::datatypes::Fields::empty(),
                            };
                            Arc::new(arrow::datatypes::Schema::new(fields))
                        }
                        Err(_) => Arc::new(arrow::datatypes::Schema::empty()),
                    }
                }
            };

            let reader = Box::new(VortexFileReader {
                runtime: rt,
                _tokio_rt: tokio_rt,
                session,
                data: bytes,
                num_rows,
                schema: arrow_schema,
            });
            if !err.is_null() {
                *err = 0;
            }
            Box::into_raw(reader)
        }
        Err(e) => {
            set_error(format!("Failed to open Vortex file: {e}"));
            if !err.is_null() {
                *err = 3;
            }
            std::ptr::null_mut()
        }
    }
}

#[no_mangle]
pub unsafe extern "C" fn vortex_reader_free(reader: *mut VortexFileReader) {
    if !reader.is_null() {
        drop(Box::from_raw(reader));
    }
}

#[no_mangle]
pub unsafe extern "C" fn vortex_reader_num_rows(reader: *const VortexFileReader) -> u64 {
    if reader.is_null() {
        return 0;
    }
    (*reader).num_rows
}

#[no_mangle]
pub unsafe extern "C" fn vortex_reader_schema(
    reader: *const VortexFileReader,
    out: *mut FFI_ArrowSchema,
) -> i32 {
    clear_error();
    if reader.is_null() || out.is_null() {
        set_error("vortex_reader_schema: null pointer".to_string());
        return 1;
    }

    match FFI_ArrowSchema::try_from((*reader).schema.as_ref()) {
        Ok(ffi_schema) => {
            std::ptr::write(out, ffi_schema);
            0
        }
        Err(e) => {
            set_error(format!("Failed to export schema: {e}"));
            1
        }
    }
}

#[no_mangle]
pub unsafe extern "C" fn vortex_reader_can_prune(
    reader: *const VortexFileReader,
    filter_buf: *const u8,
    filter_len: u32,
    err: *mut i32,
) -> i32 {
    clear_error();
    if reader.is_null() {
        if !err.is_null() {
            *err = 1;
        }
        return 0;
    }

    let r = &*reader;

    // Deserialize the filter.
    let filter_data = if !filter_buf.is_null() && filter_len > 0 {
        Some(std::slice::from_raw_parts(filter_buf, filter_len as usize))
    } else {
        if !err.is_null() {
            *err = 0;
        }
        return 0; // No filter means cannot prune.
    };

    let expr = match filter::deserialize_filter(filter_data.unwrap(), &r.schema) {
        Ok(Some(expr)) => expr,
        Ok(None) => {
            if !err.is_null() {
                *err = 0;
            }
            return 0;
        }
        Err(e) => {
            set_error(format!("Failed to deserialize filter: {e}"));
            if !err.is_null() {
                *err = 2;
            }
            return 0;
        }
    };

    // Check file-level pruning (synchronous in 0.64).
    let result = r
        .session
        .open_options()
        .open_buffer(r.data.clone())
        .and_then(|file| file.can_prune(&expr));

    match result {
        Ok(true) => {
            if !err.is_null() {
                *err = 0;
            }
            1
        }
        Ok(false) => {
            if !err.is_null() {
                *err = 0;
            }
            0
        }
        Err(e) => {
            set_error(format!("Failed to check pruning: {e}"));
            if !err.is_null() {
                *err = 3;
            }
            0
        }
    }
}

#[no_mangle]
pub unsafe extern "C" fn vortex_reader_scan(
    reader: *mut VortexFileReader,
    col_indices: *const i32,
    num_cols: u32,
    filter_buf: *const u8,
    filter_len: u32,
    row_range_start: u64,
    row_range_end: u64,
    err: *mut i32,
) -> *mut VortexScanIterator {
    clear_error();
    if reader.is_null() {
        set_error("vortex_reader_scan: null reader".to_string());
        if !err.is_null() {
            *err = 1;
        }
        return std::ptr::null_mut();
    }

    let r = &*reader;

    // Deserialize filter if present.
    let filter_expr = if !filter_buf.is_null() && filter_len > 0 {
        let buf = std::slice::from_raw_parts(filter_buf, filter_len as usize);
        match filter::deserialize_filter(buf, &r.schema) {
            Ok(expr) => expr,
            Err(e) => {
                set_error(format!("Failed to deserialize filter: {e}"));
                if !err.is_null() {
                    *err = 2;
                }
                return std::ptr::null_mut();
            }
        }
    } else {
        None
    };

    // Build projection expression from column indices.
    let _projection_indices: Option<Vec<usize>> = if !col_indices.is_null() && num_cols > 0 {
        let indices = std::slice::from_raw_parts(col_indices, num_cols as usize);
        Some(indices.iter().map(|&i| i as usize).collect())
    } else {
        None
    };

    // Open the file from buffer (synchronous).
    let file = match r.session.open_options().open_buffer(r.data.clone()) {
        Ok(f) => f,
        Err(e) => {
            set_error(format!("Failed to open Vortex file for scan: {e}"));
            if !err.is_null() {
                *err = 3;
            }
            return std::ptr::null_mut();
        }
    };

    // Build the scan.
    let mut builder = match file.scan() {
        Ok(b) => b,
        Err(e) => {
            set_error(format!("Failed to create scan builder: {e}"));
            if !err.is_null() {
                *err = 3;
            }
            return std::ptr::null_mut();
        }
    };

    if let Some(ref expr) = filter_expr {
        builder = builder.with_filter(expr.clone());
    }

    if row_range_start > 0 || row_range_end > 0 {
        let end = if row_range_end > 0 {
            row_range_end
        } else {
            r.num_rows
        };
        builder = builder.with_row_range(row_range_start..end);
    }

    // Use the reader's stored TokioRuntime for blocking the scan.
    let tokio_runtime = TokioRuntime::new(r.runtime.handle().clone());

    // Convert to RecordBatchReader (synchronous in 0.64).
    let schema = r.schema.clone();
    let result = builder.into_record_batch_reader(schema, &tokio_runtime);

    match result {
        Ok(batch_reader) => {
            let mut batches = Vec::new();
            for batch_result in batch_reader {
                match batch_result {
                    Ok(batch) => batches.push(batch),
                    Err(e) => {
                        set_error(format!("Failed to read batch: {e}"));
                        if !err.is_null() {
                            *err = 3;
                        }
                        return std::ptr::null_mut();
                    }
                }
            }

            let iter = Box::new(VortexScanIterator {
                batches,
                current: 0,
            });
            if !err.is_null() {
                *err = 0;
            }
            Box::into_raw(iter)
        }
        Err(e) => {
            set_error(format!("Failed to execute scan: {e}"));
            if !err.is_null() {
                *err = 3;
            }
            std::ptr::null_mut()
        }
    }
}

#[no_mangle]
pub unsafe extern "C" fn vortex_scan_iterator_free(iter: *mut VortexScanIterator) {
    if !iter.is_null() {
        drop(Box::from_raw(iter));
    }
}

#[no_mangle]
pub unsafe extern "C" fn vortex_scan_iterator_next(
    iter: *mut VortexScanIterator,
    _max_rows: u64,
    out_array: *mut FFI_ArrowArray,
    out_schema: *mut FFI_ArrowSchema,
    err: *mut i32,
) -> u64 {
    clear_error();
    if iter.is_null() || out_array.is_null() || out_schema.is_null() {
        if !err.is_null() {
            *err = 1;
        }
        return 0;
    }

    let it = &mut *iter;
    if it.current >= it.batches.len() {
        if !err.is_null() {
            *err = 0;
        }
        return 0; // End of scan.
    }

    let batch = &it.batches[it.current];
    it.current += 1;

    let struct_array: arrow::array::StructArray = batch.clone().into();
    match to_ffi(&struct_array.into_data()) {
        Ok((ffi_array, ffi_schema)) => {
            let num_rows = batch.num_rows() as u64;
            std::ptr::write(out_array, ffi_array);
            std::ptr::write(out_schema, ffi_schema);
            if !err.is_null() {
                *err = 0;
            }
            num_rows
        }
        Err(e) => {
            set_error(format!("Failed to export batch to Arrow FFI: {e}"));
            if !err.is_null() {
                *err = 2;
            }
            0
        }
    }
}

// ---------- Error API ----------

#[no_mangle]
pub unsafe extern "C" fn vortex_last_error() -> *const std::ffi::c_char {
    thread_local! {
        static ERROR_BUF: RefCell<Option<std::ffi::CString>> = RefCell::new(None);
    }
    ERROR_BUF.with(|buf| {
        LAST_ERROR.with(|e| {
            let err = e.borrow();
            if let Some(ref msg) = *err {
                let cstr = std::ffi::CString::new(msg.as_str()).unwrap_or_default();
                let ptr = cstr.as_ptr();
                *buf.borrow_mut() = Some(cstr);
                ptr
            } else {
                *buf.borrow_mut() = None;
                std::ptr::null()
            }
        })
    })
}
