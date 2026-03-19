/*
 * Copyright (c) ByteDance Ltd. and/or its affiliates.
 * SPDX-License-Identifier: Apache-2.0
 */

#pragma once

#include <memory>
#include <string>
#include <vector>

#include "bolt/dwio/common/Reader.h"
#include "bolt/dwio/common/ReaderFactory.h"

// Forward declarations for Vortex FFI handles.
struct VortexFileReader;
struct VortexScanIterator;

namespace bytedance::bolt::vortex::reader {

/**
 * Factory for creating VortexReader instances.
 */
class VortexReaderFactory : public dwio::common::ReaderFactory {
 public:
  VortexReaderFactory() : ReaderFactory(dwio::common::FileFormat::VORTEX) {}

  std::unique_ptr<dwio::common::Reader> createReader(
      std::unique_ptr<dwio::common::BufferedInput> input,
      const dwio::common::ReaderOptions& options) override;
};

/**
 * Reads a Vortex file. Provides schema and metadata access.
 * Actual data reading is done through VortexRowReader.
 */
class VortexReader : public dwio::common::Reader {
 public:
  VortexReader(
      std::unique_ptr<dwio::common::BufferedInput> input,
      const dwio::common::ReaderOptions& options);

  ~VortexReader() override;

  std::optional<uint64_t> numberOfRows() const override;

  std::unique_ptr<dwio::common::ColumnStatistics> columnStatistics(
      uint32_t index) const override;

  const bolt::RowTypePtr& rowType() const override;

  const std::shared_ptr<const dwio::common::TypeWithId>& typeWithId()
      const override;

  std::unique_ptr<dwio::common::RowReader> createRowReader(
      const dwio::common::RowReaderOptions& options = {}) const override;

 private:
  /// The raw file data loaded into memory.
  std::string fileData_;
  /// FFI reader handle.
  VortexFileReader* ffiReader_{nullptr};
  /// Cached schema.
  bolt::RowTypePtr rowType_;
  /// Cached type with ID.
  mutable std::shared_ptr<const dwio::common::TypeWithId> typeWithId_;
  /// Reader options.
  dwio::common::ReaderOptions options_;
};

/**
 * Reads rows from a Vortex file with projection and filter pushdown.
 * Filters from ScanSpec are serialized and passed to Vortex's internal
 * 4-level filter pipeline (file stats, zone pruning, row-level,
 * encoding-aware).
 */
class VortexRowReader : public dwio::common::RowReader {
 public:
  VortexRowReader(
      VortexFileReader* ffiReader,
      const dwio::common::RowReaderOptions& options,
      const bolt::RowTypePtr& fileSchema,
      memory::MemoryPool* pool);

  ~VortexRowReader() override;

  uint64_t next(
      uint64_t size,
      bolt::VectorPtr& result,
      const dwio::common::Mutation* mutation = nullptr) override;

  int64_t nextRowNumber() override;

  int64_t nextReadSize(uint64_t size) override;

  void updateRuntimeStats(
      dwio::common::RuntimeStatistics& stats) const override;

  void resetFilterCaches() override;

  std::optional<size_t> estimatedRowSize() const override;

 private:
  VortexFileReader* ffiReader_;
  VortexScanIterator* scanIterator_{nullptr};
  memory::MemoryPool* pool_;
  bolt::RowTypePtr fileSchema_;
  int64_t currentRow_{0};
  uint64_t totalRows_{0};
  bool atEnd_{false};
};

} // namespace bytedance::bolt::vortex::reader
