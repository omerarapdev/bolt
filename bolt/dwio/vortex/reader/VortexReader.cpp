/*
 * Copyright (c) ByteDance Ltd. and/or its affiliates.
 * SPDX-License-Identifier: Apache-2.0
 */

#include "bolt/dwio/vortex/reader/VortexReader.h"

#include <cstring>
#include <stdexcept>

#include "bolt/dwio/vortex/reader/FilterSerializer.h"
#include "bolt/vector/arrow/Abi.h"
#include "bolt/vector/arrow/Bridge.h"

extern "C" {
#include "bolt/dwio/vortex/ffi/include/vortex_ffi.h"
}

namespace bytedance::bolt::vortex::reader {

// --- VortexReaderFactory ---

std::unique_ptr<dwio::common::Reader> VortexReaderFactory::createReader(
    std::unique_ptr<dwio::common::BufferedInput> input,
    const dwio::common::ReaderOptions& options) {
  return std::make_unique<VortexReader>(std::move(input), options);
}

// --- VortexReader ---

VortexReader::VortexReader(
    std::unique_ptr<dwio::common::BufferedInput> input,
    const dwio::common::ReaderOptions& options)
    : options_(options) {
  // Read the entire file into memory (Vortex needs random access).
  auto stream = input->loadCompleteFile();
  const void* buf;
  int32_t size;
  // Read all data from the stream.
  while (stream->Next(&buf, &size)) {
    fileData_.append(static_cast<const char*>(buf), size);
  }

  // Open via FFI.
  int err = 0;
  ffiReader_ = vortex_reader_open(
      reinterpret_cast<const uint8_t*>(fileData_.data()),
      fileData_.size(),
      &err);
  if (!ffiReader_ || err != 0) {
    const char* errMsg = vortex_last_error();
    BOLT_FAIL(
        "Failed to open Vortex file: {}",
        errMsg ? errMsg : "unknown error");
  }

  // Extract schema via Arrow C Data Interface.
  ArrowSchema arrowSchema;
  std::memset(&arrowSchema, 0, sizeof(arrowSchema));
  int schemaErr = vortex_reader_schema(ffiReader_, &arrowSchema);
  if (schemaErr != 0) {
    const char* errMsg = vortex_last_error();
    BOLT_FAIL(
        "Failed to read Vortex schema: {}",
        errMsg ? errMsg : "unknown error");
  }

  // Convert Arrow schema to Bolt RowType.
  auto type = importFromArrow(arrowSchema);
  rowType_ = std::dynamic_pointer_cast<const RowType>(type);
  if (!rowType_) {
    BOLT_FAIL("Vortex file schema is not a struct type");
  }
}

VortexReader::~VortexReader() {
  if (ffiReader_) {
    vortex_reader_free(ffiReader_);
    ffiReader_ = nullptr;
  }
}

std::optional<uint64_t> VortexReader::numberOfRows() const {
  if (!ffiReader_) {
    return std::nullopt;
  }
  return vortex_reader_num_rows(ffiReader_);
}

std::unique_ptr<dwio::common::ColumnStatistics> VortexReader::columnStatistics(
    uint32_t /*index*/) const {
  // Vortex column statistics are not exposed via FFI yet.
  return nullptr;
}

const bolt::RowTypePtr& VortexReader::rowType() const {
  return rowType_;
}

const std::shared_ptr<const dwio::common::TypeWithId>&
VortexReader::typeWithId() const {
  if (!typeWithId_) {
    typeWithId_ = dwio::common::TypeWithId::create(rowType_);
  }
  return typeWithId_;
}

std::unique_ptr<dwio::common::RowReader> VortexReader::createRowReader(
    const dwio::common::RowReaderOptions& options) const {
  return std::make_unique<VortexRowReader>(
      ffiReader_,
      options,
      rowType_,
      &options_.getMemoryPool());
}

// --- VortexRowReader ---

VortexRowReader::VortexRowReader(
    VortexFileReader* ffiReader,
    const dwio::common::RowReaderOptions& options,
    const bolt::RowTypePtr& fileSchema,
    memory::MemoryPool* pool)
    : ffiReader_(ffiReader), pool_(pool), fileSchema_(fileSchema) {
  totalRows_ = vortex_reader_num_rows(ffiReader_);

  // Extract column projection from ScanSpec.
  std::vector<int32_t> colIndices;
  auto scanSpec = options.getScanSpec();

  // Serialize filters from ScanSpec.
  std::vector<uint8_t> filterBuf;
  if (scanSpec) {
    // Get field names for the serializer.
    std::vector<std::string> fieldNames;
    for (auto i = 0; i < fileSchema_->size(); ++i) {
      fieldNames.push_back(fileSchema_->nameOf(i));
    }
    filterBuf = FilterSerializer::serialize(*scanSpec, fieldNames);
  }

  // Create the scan iterator via FFI.
  int err = 0;
  scanIterator_ = vortex_reader_scan(
      ffiReader_,
      colIndices.empty() ? nullptr : colIndices.data(),
      static_cast<uint32_t>(colIndices.size()),
      filterBuf.empty() ? nullptr : filterBuf.data(),
      static_cast<uint32_t>(filterBuf.size()),
      0, // row_range_start
      0, // row_range_end (0 = all)
      &err);

  if (!scanIterator_ || err != 0) {
    const char* errMsg = vortex_last_error();
    BOLT_FAIL(
        "Failed to create Vortex scan: {}",
        errMsg ? errMsg : "unknown error");
  }
}

VortexRowReader::~VortexRowReader() {
  if (scanIterator_) {
    vortex_scan_iterator_free(scanIterator_);
    scanIterator_ = nullptr;
  }
}

uint64_t VortexRowReader::next(
    uint64_t size,
    bolt::VectorPtr& result,
    const dwio::common::Mutation* /*mutation*/) {
  if (atEnd_ || !scanIterator_) {
    return 0;
  }

  ArrowArray arrowArray;
  ArrowSchema arrowSchema;
  std::memset(&arrowArray, 0, sizeof(arrowArray));
  std::memset(&arrowSchema, 0, sizeof(arrowSchema));

  int err = 0;
  uint64_t numRows = vortex_scan_iterator_next(
      scanIterator_, size, &arrowArray, &arrowSchema, &err);

  if (numRows == 0 || err != 0) {
    atEnd_ = true;
    return 0;
  }

  // Convert Arrow arrays to Bolt VectorPtr via zero-copy bridge.
  ArrowOptions arrowOptions;
  result =
      importFromArrowAsOwner(arrowSchema, arrowArray, arrowOptions, pool_);

  currentRow_ += numRows;
  return numRows;
}

int64_t VortexRowReader::nextRowNumber() {
  if (atEnd_) {
    return kAtEnd;
  }
  return currentRow_;
}

int64_t VortexRowReader::nextReadSize(uint64_t size) {
  if (atEnd_) {
    return kAtEnd;
  }
  auto remaining = totalRows_ - currentRow_;
  return std::min(static_cast<uint64_t>(remaining), size);
}

void VortexRowReader::updateRuntimeStats(
    dwio::common::RuntimeStatistics& /*stats*/) const {
  // No additional stats to report currently.
}

void VortexRowReader::resetFilterCaches() {
  // Vortex manages filter caching internally (selectivity histograms etc.).
}

std::optional<size_t> VortexRowReader::estimatedRowSize() const {
  return std::nullopt;
}

} // namespace bytedance::bolt::vortex::reader
