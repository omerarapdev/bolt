/*
 * Copyright (c) ByteDance Ltd. and/or its affiliates.
 * SPDX-License-Identifier: Apache-2.0
 */

#pragma once

#include <memory>
#include <string>

#include "bolt/dwio/common/Writer.h"
#include "bolt/dwio/common/WriterFactory.h"

// Forward declaration for Vortex FFI handle.
struct VortexFileWriter;

namespace bytedance::bolt::vortex::writer {

/**
 * Factory for creating VortexWriter instances.
 */
class VortexWriterFactory : public dwio::common::WriterFactory {
 public:
  VortexWriterFactory() : WriterFactory(dwio::common::FileFormat::VORTEX) {}

  std::unique_ptr<dwio::common::Writer> createWriter(
      std::unique_ptr<dwio::common::FileSink> sink,
      const dwio::common::WriterOptions& options) override;
};

/**
 * Writes data to a Vortex file.
 *
 * Data flow:
 *   Bolt VectorPtr -> exportToArrow() -> Arrow C Data Interface
 *   -> Rust FFI -> Vortex encoding/compression -> Vortex file on disk
 *
 * Vortex internally manages segment boundaries, encoding selection,
 * compression, and file statistics generation.
 */
class VortexWriter : public dwio::common::Writer {
 public:
  VortexWriter(
      std::unique_ptr<dwio::common::FileSink> sink,
      const dwio::common::WriterOptions& options);

  ~VortexWriter() override;

  void write(const VectorPtr& data) override;

  void flush() override;

  void close() override;

  void abort() override;

 private:
  std::unique_ptr<dwio::common::FileSink> sink_;
  VortexFileWriter* ffiWriter_{nullptr};
  memory::MemoryPool* pool_;
  std::string filePath_;
};

} // namespace bytedance::bolt::vortex::writer
