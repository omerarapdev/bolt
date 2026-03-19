// Copyright (c) ByteDance Ltd. and/or its affiliates.
// SPDX-License-Identifier: Apache-2.0

//! Vortex file writer FFI bridge.
//!
//! Wraps Vortex's Writer with a blocking tokio runtime,
//! adapting between Bolt's synchronous Writer::write() calls and
//! Vortex's async Writer API.

use std::ffi::CStr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use arrow::array::{Array, RecordBatch, StructArray};
use arrow::ffi::{from_ffi, FFI_ArrowArray, FFI_ArrowSchema};
use tokio::runtime::Runtime;
use vortex::VortexSessionDefault;
use vortex_array::arrow::FromArrowArray;
use vortex_file::VortexWriteOptions;
use vortex_io::runtime::BlockingRuntime;
use vortex_io::runtime::tokio::TokioRuntime;
use vortex_io::session::RuntimeSessionExt;
use vortex_session::VortexSession;

use crate::{clear_error, set_error};

/// Opaque writer handle exposed via FFI.
pub struct VortexFileWriter {
    runtime: Runtime,
    /// Keep the TokioRuntime alive so the session's Handle remains valid.
    _tokio_rt: TokioRuntime,
    session: VortexSession,
    path: String,
    #[allow(dead_code)]
    schema: arrow::datatypes::SchemaRef,
    /// Accumulated batches to write on close.
    batches: Vec<RecordBatch>,
    bytes_written: Arc<AtomicU64>,
    closed: bool,
    aborted: bool,
}

#[no_mangle]
pub unsafe extern "C" fn vortex_writer_create(
    path: *const std::ffi::c_char,
    schema: *const FFI_ArrowSchema,
    err: *mut i32,
) -> *mut VortexFileWriter {
    clear_error();

    if path.is_null() || schema.is_null() {
        set_error("vortex_writer_create: null argument".to_string());
        if !err.is_null() {
            *err = 1;
        }
        return std::ptr::null_mut();
    }

    let path_str = match CStr::from_ptr(path).to_str() {
        Ok(s) => s.to_string(),
        Err(e) => {
            set_error(format!("Invalid UTF-8 path: {e}"));
            if !err.is_null() {
                *err = 2;
            }
            return std::ptr::null_mut();
        }
    };

    // Import the Arrow schema.
    let ffi_schema = std::ptr::read(schema);
    let arrow_schema = match arrow::datatypes::Schema::try_from(&ffi_schema) {
        Ok(s) => Arc::new(s),
        Err(e) => {
            set_error(format!("Failed to import Arrow schema: {e}"));
            if !err.is_null() {
                *err = 3;
            }
            return std::ptr::null_mut();
        }
    };

    let rt = match Runtime::new() {
        Ok(rt) => rt,
        Err(e) => {
            set_error(format!("Failed to create tokio runtime: {e}"));
            if !err.is_null() {
                *err = 4;
            }
            return std::ptr::null_mut();
        }
    };

    // Configure the session with a handle to the tokio runtime so that
    // Vortex async operations (file writing) can use it.
    let tokio_rt = TokioRuntime::new(rt.handle().clone());
    let session = VortexSession::default().with_handle(tokio_rt.handle());

    let writer = Box::new(VortexFileWriter {
        runtime: rt,
        _tokio_rt: tokio_rt,
        session,
        path: path_str,
        schema: arrow_schema,
        batches: Vec::new(),
        bytes_written: Arc::new(AtomicU64::new(0)),
        closed: false,
        aborted: false,
    });

    if !err.is_null() {
        *err = 0;
    }
    Box::into_raw(writer)
}

#[no_mangle]
pub unsafe extern "C" fn vortex_writer_write(
    writer: *mut VortexFileWriter,
    array: *mut FFI_ArrowArray,
    schema: *mut FFI_ArrowSchema,
    err: *mut i32,
) -> i32 {
    clear_error();
    if writer.is_null() || array.is_null() || schema.is_null() {
        set_error("vortex_writer_write: null argument".to_string());
        if !err.is_null() {
            *err = 1;
        }
        return 1;
    }

    let w = &mut *writer;
    if w.closed || w.aborted {
        set_error("Writer is already closed or aborted".to_string());
        if !err.is_null() {
            *err = 2;
        }
        return 2;
    }

    // Import from Arrow C Data Interface.
    let ffi_array = std::ptr::read(array);
    let ffi_schema = std::ptr::read(schema);
    // Mark the input as consumed.
    std::ptr::write(array, FFI_ArrowArray::empty());

    let imported = match from_ffi(ffi_array, &ffi_schema) {
        Ok(data) => data,
        Err(e) => {
            set_error(format!("Failed to import Arrow array: {e}"));
            if !err.is_null() {
                *err = 3;
            }
            return 3;
        }
    };

    // Convert ArrayData to StructArray, then to RecordBatch.
    let struct_array = StructArray::from(imported);
    let batch = RecordBatch::from(struct_array);
    let batch_size = batch
        .columns()
        .iter()
        .map(|c| c.get_buffer_memory_size() as u64)
        .sum::<u64>();
    w.bytes_written.fetch_add(batch_size, Ordering::Relaxed);
    w.batches.push(batch);

    if !err.is_null() {
        *err = 0;
    }
    0
}

#[no_mangle]
pub unsafe extern "C" fn vortex_writer_flush(
    _writer: *mut VortexFileWriter,
    err: *mut i32,
) -> i32 {
    // Vortex manages its own segment boundaries. This is advisory only.
    if !err.is_null() {
        *err = 0;
    }
    0
}

#[no_mangle]
pub unsafe extern "C" fn vortex_writer_close(
    writer: *mut VortexFileWriter,
    err: *mut i32,
) -> u64 {
    clear_error();
    if writer.is_null() {
        if !err.is_null() {
            *err = 1;
        }
        return 0;
    }

    let w = &mut *writer;
    if w.closed {
        set_error("Writer already closed".to_string());
        if !err.is_null() {
            *err = 2;
        }
        return 0;
    }

    w.closed = true;

    // Convert accumulated batches to a Vortex file.
    let result = w.runtime.block_on(async {
        // Convert Arrow RecordBatches to Vortex arrays.
        let batches = std::mem::take(&mut w.batches);

        let mut vortex_arrays = Vec::with_capacity(batches.len());
        for batch in &batches {
            let struct_array: StructArray = batch.clone().into();
            let vortex_array =
                vortex_array::ArrayRef::from_arrow(&struct_array, false)?;
            vortex_arrays.push(vortex_array);
        }

        if vortex_arrays.is_empty() {
            return Ok::<u64, vortex_error::VortexError>(0);
        }

        // Build an ArrayStream from the vortex arrays.
        let dtype = vortex_arrays[0].dtype().clone();
        let stream = futures::stream::iter(
            vortex_arrays
                .into_iter()
                .map(Ok::<_, vortex_error::VortexError>),
        );
        let array_stream = vortex_array::stream::ArrayStreamAdapter::new(dtype, stream);

        // Write to file using tokio::fs::File which implements VortexWrite.
        let mut file = tokio::fs::File::create(&w.path).await?;

        let write_options = VortexWriteOptions::new(w.session.clone());
        let summary = write_options
            .write(&mut file, array_stream)
            .await?;

        Ok::<u64, vortex_error::VortexError>(summary.size())
    });

    match result {
        Ok(bytes) => {
            w.bytes_written.store(bytes, Ordering::Relaxed);
            if !err.is_null() {
                *err = 0;
            }
            bytes
        }
        Err(e) => {
            set_error(format!("Failed to close writer: {e}"));
            if !err.is_null() {
                *err = 3;
            }
            0
        }
    }
}

#[no_mangle]
pub unsafe extern "C" fn vortex_writer_abort(writer: *mut VortexFileWriter) {
    if !writer.is_null() {
        let w = &mut *writer;
        w.aborted = true;
        w.batches.clear();
    }
}

#[no_mangle]
pub unsafe extern "C" fn vortex_writer_free(writer: *mut VortexFileWriter) {
    if !writer.is_null() {
        drop(Box::from_raw(writer));
    }
}

#[no_mangle]
pub unsafe extern "C" fn vortex_writer_bytes_written(writer: *const VortexFileWriter) -> u64 {
    if writer.is_null() {
        return 0;
    }
    (*writer).bytes_written.load(Ordering::Relaxed)
}
