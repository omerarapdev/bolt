/*
 * Copyright (c) ByteDance Ltd. and/or its affiliates.
 * SPDX-License-Identifier: Apache-2.0
 */

#include "bolt/dwio/vortex/writer/VortexWriter.h"

#include <cstring>

#include "bolt/vector/arrow/Abi.h"
#include "bolt/vector/arrow/Bridge.h"

extern "C" {
#include "bolt/dwio/vortex/ffi/include/vortex_ffi.h"
}

namespace bytedance::bolt::vortex::writer {

// --- VortexWriterFactory ---

std::unique_ptr<dwio::common::Writer> VortexWriterFactory::createWriter(
    std::unique_ptr<dwio::common::FileSink> sink,
    const dwio::common::WriterOptions& options) {
  return std::make_unique<VortexWriter>(std::move(sink), options);
}

// --- VortexWriter ---

VortexWriter::VortexWriter(
    std::unique_ptr<dwio::common::FileSink> sink,
    const dwio::common::WriterOptions& options)
    : sink_(std::move(sink)), pool_(options.memoryPool) {
  // Get file path from the sink.
  filePath_ = sink_->name();

  // Export the schema to Arrow format.
  ArrowSchema arrowSchema;
  std::memset(&arrowSchema, 0, sizeof(arrowSchema));
  ArrowOptions arrowOptions;
  exportToArrow(
      BaseVector::create(options.schema, 0, pool_), arrowSchema, arrowOptions);

  // Create the FFI writer. The Rust side takes ownership of the schema
  // via std::ptr::read, so we must NOT release it here to avoid double-free.
  int err = 0;
  ffiWriter_ = vortex_writer_create(filePath_.c_str(), &arrowSchema, &err);

  if (!ffiWriter_ || err != 0) {
    const char* errMsg = vortex_last_error();
    BOLT_FAIL(
        "Failed to create Vortex writer: {}",
        errMsg ? errMsg : "unknown error");
  }

  setState(State::kRunning);
}

VortexWriter::~VortexWriter() {
  if (ffiWriter_) {
    if (isRunning()) {
      // If not explicitly closed or aborted, abort to clean up.
      vortex_writer_abort(ffiWriter_);
    }
    vortex_writer_free(ffiWriter_);
    ffiWriter_ = nullptr;
  }
}

void VortexWriter::write(const VectorPtr& data) {
  checkRunning();

  // Export Bolt vector to Arrow C Data Interface.
  ArrowArray arrowArray;
  ArrowSchema arrowSchema;
  std::memset(&arrowArray, 0, sizeof(arrowArray));
  std::memset(&arrowSchema, 0, sizeof(arrowSchema));

  ArrowOptions arrowOptions;
  exportToArrow(data, arrowArray, pool_, arrowOptions);
  exportToArrow(data, arrowSchema, arrowOptions);

  // Pass to Vortex via FFI. The Rust side takes ownership of both the array
  // (explicitly consumed via FFI_ArrowArray::empty()) and the schema
  // (via std::ptr::read). We must NOT release them here to avoid double-free.
  int err = 0;
  int result =
      vortex_writer_write(ffiWriter_, &arrowArray, &arrowSchema, &err);

  if (result != 0 || err != 0) {
    const char* errMsg = vortex_last_error();
    BOLT_FAIL(
        "Failed to write to Vortex file: {}",
        errMsg ? errMsg : "unknown error");
  }
}

void VortexWriter::flush() {
  checkRunning();
  // Advisory flush — Vortex manages its own segment boundaries.
  int err = 0;
  vortex_writer_flush(ffiWriter_, &err);
}

void VortexWriter::close() {
  checkRunning();

  int err = 0;
  uint64_t bytesWritten = vortex_writer_close(ffiWriter_, &err);

  if (err != 0) {
    const char* errMsg = vortex_last_error();
    BOLT_FAIL(
        "Failed to close Vortex writer: {}",
        errMsg ? errMsg : "unknown error");
  }

  setState(State::kClosed);
}

void VortexWriter::abort() {
  vortex_writer_abort(ffiWriter_);
  setState(State::kAborted);
}

} // namespace bytedance::bolt::vortex::writer
