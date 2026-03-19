/*
 * Copyright (c) ByteDance Ltd. and/or its affiliates.
 * SPDX-License-Identifier: Apache-2.0
 */

#include <gtest/gtest.h>

#include <cstring>
#include <filesystem>

#include "bolt/common/memory/Memory.h"
#include "bolt/dwio/common/BufferedInput.h"
#include "bolt/dwio/common/FileSink.h"
#include "bolt/dwio/common/Options.h"
#include "bolt/dwio/common/ReaderFactory.h"
#include "bolt/dwio/common/WriterFactory.h"
#include "bolt/dwio/vortex/RegisterVortexReader.h"
#include "bolt/dwio/vortex/RegisterVortexWriter.h"
#include "bolt/exec/tests/utils/TempDirectoryPath.h"
#include "bolt/vector/tests/utils/VectorTestBase.h"

using namespace bytedance::bolt;
using namespace bytedance::bolt::dwio::common;
using namespace bytedance::bolt::vortex;

class VortexWriterTest : public ::testing::Test, public test::VectorTestBase {
 protected:
  static void SetUpTestSuite() {
    memory::MemoryManager::testingSetInstance({});
    registerVortexReaderFactory();
    registerVortexWriterFactory();
    dwio::common::LocalFileSink::registerFactory();
  }

  static void TearDownTestSuite() {
    unregisterVortexReaderFactory();
    unregisterVortexWriterFactory();
  }

  void SetUp() override {
    rootPool_ = memory::memoryManager()->addRootPool("VortexWriterTest");
    leafPool_ = rootPool_->addLeafChild("VortexWriterTest");
    tempPath_ = exec::test::TempDirectoryPath::create();
  }

  std::unique_ptr<dwio::common::Writer> createWriter(
      const std::string& fileName,
      const TypePtr& schema) {
    auto filePath = tempPath_->getPath() + "/" + fileName;
    dwio::common::WriterOptions writerOptions;
    writerOptions.schema = schema;
    writerOptions.memoryPool = leafPool_.get();

    auto sink = std::make_unique<dwio::common::LocalFileSink>(
        filePath, dwio::common::FileSink::Options{});

    auto writerFactory = getWriterFactory(FileFormat::VORTEX);
    return writerFactory->createWriter(std::move(sink), writerOptions);
  }

  std::unique_ptr<dwio::common::Reader> openVortexFile(
      const std::string& filePath) {
    dwio::common::ReaderOptions readerOptions(leafPool_.get());
    auto readFile = std::make_shared<LocalReadFile>(filePath);
    auto input = std::make_unique<dwio::common::BufferedInput>(
        readFile, *leafPool_);
    auto factory = getReaderFactory(FileFormat::VORTEX);
    return factory->createReader(std::move(input), readerOptions);
  }

  std::string filePath(const std::string& name) {
    return tempPath_->getPath() + "/" + name;
  }

  std::shared_ptr<memory::MemoryPool> rootPool_;
  std::shared_ptr<memory::MemoryPool> leafPool_;
  std::shared_ptr<exec::test::TempDirectoryPath> tempPath_;
};

// ============================================================================
// Registration & enum tests
// ============================================================================

TEST_F(VortexWriterTest, factoryRegistration) {
  EXPECT_TRUE(hasWriterFactory(FileFormat::VORTEX));
  auto factory = getWriterFactory(FileFormat::VORTEX);
  ASSERT_NE(factory, nullptr);
  EXPECT_EQ(factory->fileFormat(), FileFormat::VORTEX);
}

TEST_F(VortexWriterTest, fileFormatEnum) {
  EXPECT_EQ(toFileFormat("vortex"), FileFormat::VORTEX);
  EXPECT_EQ(toString(FileFormat::VORTEX), "vortex");
}

// ============================================================================
// Writer state machine tests
// ============================================================================

TEST_F(VortexWriterTest, writeAndClose) {
  auto schema = ROW({"val"}, {BIGINT()});
  auto writer = createWriter("basic.vrtx", schema);

  auto data = makeRowVector(
      {"val"}, {makeFlatVector<int64_t>({1, 2, 3, 4, 5})});
  writer->write(data);
  EXPECT_NO_THROW(writer->close());

  EXPECT_EQ(writer->state(), dwio::common::Writer::State::kClosed);
}

TEST_F(VortexWriterTest, writeAfterCloseThrows) {
  auto schema = ROW({"a"}, {BIGINT()});
  auto writer = createWriter("closed_write.vrtx", schema);

  auto data = makeRowVector(
      {"a"}, {makeFlatVector<int64_t>({1, 2, 3})});
  writer->write(data);
  writer->close();

  EXPECT_THROW(writer->write(data), std::exception);
}

TEST_F(VortexWriterTest, closeAfterCloseThrows) {
  auto schema = ROW({"a"}, {BIGINT()});
  auto writer = createWriter("double_close.vrtx", schema);

  auto data = makeRowVector(
      {"a"}, {makeFlatVector<int64_t>({1})});
  writer->write(data);
  writer->close();

  EXPECT_THROW(writer->close(), std::exception);
}

TEST_F(VortexWriterTest, abortDiscards) {
  auto schema = ROW({"x"}, {BIGINT()});
  auto writer = createWriter("aborted.vrtx", schema);

  auto data = makeRowVector(
      {"x"}, {makeFlatVector<int64_t>({10, 20, 30})});
  writer->write(data);
  writer->abort();

  EXPECT_EQ(writer->state(), dwio::common::Writer::State::kAborted);
}

TEST_F(VortexWriterTest, writeAfterAbortThrows) {
  auto schema = ROW({"a"}, {BIGINT()});
  auto writer = createWriter("abort_write.vrtx", schema);

  auto data = makeRowVector(
      {"a"}, {makeFlatVector<int64_t>({1})});
  writer->write(data);
  writer->abort();

  EXPECT_THROW(writer->write(data), std::exception);
}

TEST_F(VortexWriterTest, flushDoesNotThrow) {
  auto schema = ROW({"a"}, {BIGINT()});
  auto writer = createWriter("flush.vrtx", schema);

  auto data = makeRowVector(
      {"a"}, {makeFlatVector<int64_t>({1, 2, 3})});
  writer->write(data);
  EXPECT_NO_THROW(writer->flush());

  writer->close();
}

TEST_F(VortexWriterTest, destructorAbortsRunningWriter) {
  auto schema = ROW({"a"}, {BIGINT()});

  {
    auto writer = createWriter("destructor.vrtx", schema);
    auto data = makeRowVector(
        {"a"}, {makeFlatVector<int64_t>({1, 2, 3})});
    writer->write(data);
    // Writer destroyed without close() or abort() — destructor should handle.
  }
  // No crash = success.
}

// ============================================================================
// Writer data output tests
// ============================================================================

TEST_F(VortexWriterTest, writeMultipleBatches) {
  auto path = filePath("multi_batch.vrtx");
  auto schema = ROW({"id"}, {BIGINT()});

  dwio::common::WriterOptions writerOptions;
  writerOptions.schema = schema;
  writerOptions.memoryPool = leafPool_.get();
  auto sink = std::make_unique<dwio::common::LocalFileSink>(
      path, dwio::common::FileSink::Options{});
  auto writer =
      getWriterFactory(FileFormat::VORTEX)
          ->createWriter(std::move(sink), writerOptions);

  // Write 3 separate batches.
  for (int batch = 0; batch < 3; ++batch) {
    auto data = makeRowVector(
        {"id"},
        {makeFlatVector<int64_t>(
            10, [batch](auto row) { return batch * 10 + row; })});
    writer->write(data);
  }
  writer->close();

  auto reader = openVortexFile(path);
  EXPECT_EQ(reader->numberOfRows(), 30);

  auto rowReader = reader->createRowReader();
  uint64_t totalRead = 0;
  std::vector<int64_t> allValues;
  while (true) {
    VectorPtr result;
    uint64_t rowsRead = rowReader->next(100, result);
    if (rowsRead == 0)
      break;
    totalRead += rowsRead;
    auto rowResult = std::dynamic_pointer_cast<RowVector>(result);
    auto col = rowResult->childAt(0)->asFlatVector<int64_t>();
    for (uint64_t i = 0; i < rowsRead; ++i) {
      allValues.push_back(col->valueAt(i));
    }
  }
  EXPECT_EQ(totalRead, 30);

  for (int i = 0; i < 30; ++i) {
    EXPECT_EQ(allValues[i], i);
  }
}

TEST_F(VortexWriterTest, writeIntegerData) {
  auto path = filePath("int_data.vrtx");
  auto schema = ROW({"v"}, {BIGINT()});

  dwio::common::WriterOptions writerOptions;
  writerOptions.schema = schema;
  writerOptions.memoryPool = leafPool_.get();
  auto sink = std::make_unique<dwio::common::LocalFileSink>(
      path, dwio::common::FileSink::Options{});
  auto writer =
      getWriterFactory(FileFormat::VORTEX)
          ->createWriter(std::move(sink), writerOptions);

  auto data = makeRowVector(
      {"v"}, {makeFlatVector<int64_t>({-100, 0, 42, 999})});
  writer->write(data);
  writer->close();

  auto reader = openVortexFile(path);
  EXPECT_EQ(reader->numberOfRows(), 4);

  auto rowReader = reader->createRowReader();
  VectorPtr result;
  EXPECT_EQ(rowReader->next(10, result), 4);

  auto rowResult = std::dynamic_pointer_cast<RowVector>(result);
  auto col = rowResult->childAt(0)->asFlatVector<int64_t>();
  EXPECT_EQ(col->valueAt(0), -100);
  EXPECT_EQ(col->valueAt(1), 0);
  EXPECT_EQ(col->valueAt(2), 42);
  EXPECT_EQ(col->valueAt(3), 999);
}

TEST_F(VortexWriterTest, writeDoubleData) {
  auto path = filePath("double_data.vrtx");
  auto schema = ROW({"price"}, {DOUBLE()});

  dwio::common::WriterOptions writerOptions;
  writerOptions.schema = schema;
  writerOptions.memoryPool = leafPool_.get();
  auto sink = std::make_unique<dwio::common::LocalFileSink>(
      path, dwio::common::FileSink::Options{});
  auto writer =
      getWriterFactory(FileFormat::VORTEX)
          ->createWriter(std::move(sink), writerOptions);

  auto data = makeRowVector(
      {"price"}, {makeFlatVector<double>({0.0, 1.1, -2.2, 99.99})});
  writer->write(data);
  writer->close();

  auto reader = openVortexFile(path);
  EXPECT_EQ(reader->numberOfRows(), 4);

  auto rowReader = reader->createRowReader();
  VectorPtr result;
  EXPECT_EQ(rowReader->next(10, result), 4);

  auto rowResult = std::dynamic_pointer_cast<RowVector>(result);
  auto col = rowResult->childAt(0)->asFlatVector<double>();
  EXPECT_DOUBLE_EQ(col->valueAt(0), 0.0);
  EXPECT_DOUBLE_EQ(col->valueAt(1), 1.1);
  EXPECT_DOUBLE_EQ(col->valueAt(2), -2.2);
  EXPECT_DOUBLE_EQ(col->valueAt(3), 99.99);
}

TEST_F(VortexWriterTest, writeStringData) {
  auto path = filePath("str_data.vrtx");
  auto schema = ROW({"name"}, {VARCHAR()});

  dwio::common::WriterOptions writerOptions;
  writerOptions.schema = schema;
  writerOptions.memoryPool = leafPool_.get();
  auto sink = std::make_unique<dwio::common::LocalFileSink>(
      path, dwio::common::FileSink::Options{});
  auto writer =
      getWriterFactory(FileFormat::VORTEX)
          ->createWriter(std::move(sink), writerOptions);

  auto data = makeRowVector(
      {"name"},
      {makeFlatVector<StringView>(
          {StringView("alice"), StringView("bob"), StringView(""),
           StringView("charlie")})});
  writer->write(data);
  writer->close();

  auto reader = openVortexFile(path);
  EXPECT_EQ(reader->numberOfRows(), 4);

  auto rowReader = reader->createRowReader();
  VectorPtr result;
  EXPECT_EQ(rowReader->next(10, result), 4);

  auto rowResult = std::dynamic_pointer_cast<RowVector>(result);
  auto col = rowResult->childAt(0)->asFlatVector<StringView>();
  EXPECT_EQ(col->valueAt(0).str(), "alice");
  EXPECT_EQ(col->valueAt(1).str(), "bob");
  EXPECT_EQ(col->valueAt(2).str(), "");
  EXPECT_EQ(col->valueAt(3).str(), "charlie");
}

TEST_F(VortexWriterTest, writeBooleanData) {
  auto path = filePath("bool_data.vrtx");
  auto schema = ROW({"flag"}, {BOOLEAN()});

  dwio::common::WriterOptions writerOptions;
  writerOptions.schema = schema;
  writerOptions.memoryPool = leafPool_.get();
  auto sink = std::make_unique<dwio::common::LocalFileSink>(
      path, dwio::common::FileSink::Options{});
  auto writer =
      getWriterFactory(FileFormat::VORTEX)
          ->createWriter(std::move(sink), writerOptions);

  auto data = makeRowVector(
      {"flag"}, {makeFlatVector<bool>({true, false, true, false})});
  writer->write(data);
  writer->close();

  auto reader = openVortexFile(path);
  EXPECT_EQ(reader->numberOfRows(), 4);

  auto rowReader = reader->createRowReader();
  VectorPtr result;
  EXPECT_EQ(rowReader->next(10, result), 4);

  auto rowResult = std::dynamic_pointer_cast<RowVector>(result);
  auto col = rowResult->childAt(0)->asFlatVector<bool>();
  EXPECT_EQ(col->valueAt(0), true);
  EXPECT_EQ(col->valueAt(1), false);
  EXPECT_EQ(col->valueAt(2), true);
  EXPECT_EQ(col->valueAt(3), false);
}

TEST_F(VortexWriterTest, writeNullableData) {
  auto path = filePath("nullable_data.vrtx");
  auto schema = ROW({"val"}, {BIGINT()});

  dwio::common::WriterOptions writerOptions;
  writerOptions.schema = schema;
  writerOptions.memoryPool = leafPool_.get();
  auto sink = std::make_unique<dwio::common::LocalFileSink>(
      path, dwio::common::FileSink::Options{});
  auto writer =
      getWriterFactory(FileFormat::VORTEX)
          ->createWriter(std::move(sink), writerOptions);

  auto data = makeRowVector(
      {"val"},
      {makeNullableFlatVector<int64_t>(
          {1, std::nullopt, 3, std::nullopt, 5})});
  writer->write(data);
  writer->close();

  auto reader = openVortexFile(path);
  EXPECT_EQ(reader->numberOfRows(), 5);

  auto rowReader = reader->createRowReader();
  VectorPtr result;
  EXPECT_EQ(rowReader->next(10, result), 5);

  auto rowResult = std::dynamic_pointer_cast<RowVector>(result);
  auto col = rowResult->childAt(0);
  EXPECT_FALSE(col->isNullAt(0));
  EXPECT_TRUE(col->isNullAt(1));
  EXPECT_FALSE(col->isNullAt(2));
  EXPECT_TRUE(col->isNullAt(3));
  EXPECT_FALSE(col->isNullAt(4));
  EXPECT_EQ(col->asFlatVector<int64_t>()->valueAt(0), 1);
  EXPECT_EQ(col->asFlatVector<int64_t>()->valueAt(2), 3);
  EXPECT_EQ(col->asFlatVector<int64_t>()->valueAt(4), 5);
}

TEST_F(VortexWriterTest, writeMultiColumnData) {
  auto path = filePath("multi_col.vrtx");
  auto schema = ROW({"id", "score", "label"}, {BIGINT(), DOUBLE(), VARCHAR()});

  dwio::common::WriterOptions writerOptions;
  writerOptions.schema = schema;
  writerOptions.memoryPool = leafPool_.get();
  auto sink = std::make_unique<dwio::common::LocalFileSink>(
      path, dwio::common::FileSink::Options{});
  auto writer =
      getWriterFactory(FileFormat::VORTEX)
          ->createWriter(std::move(sink), writerOptions);

  auto data = makeRowVector(
      {"id", "score", "label"},
      {makeFlatVector<int64_t>({1, 2, 3}),
       makeFlatVector<double>({1.1, 2.2, 3.3}),
       makeFlatVector<StringView>(
           {StringView("a"), StringView("b"), StringView("c")})});
  writer->write(data);
  writer->close();

  auto reader = openVortexFile(path);
  EXPECT_EQ(reader->numberOfRows(), 3);

  auto rowType = reader->rowType();
  EXPECT_EQ(rowType->size(), 3);
  EXPECT_EQ(rowType->nameOf(0), "id");
  EXPECT_EQ(rowType->nameOf(1), "score");
  EXPECT_EQ(rowType->nameOf(2), "label");

  auto rowReader = reader->createRowReader();
  VectorPtr result;
  EXPECT_EQ(rowReader->next(10, result), 3);

  auto rowResult = std::dynamic_pointer_cast<RowVector>(result);
  auto idCol = rowResult->childAt(0)->asFlatVector<int64_t>();
  auto scoreCol = rowResult->childAt(1)->asFlatVector<double>();
  auto labelCol = rowResult->childAt(2)->asFlatVector<StringView>();

  EXPECT_EQ(idCol->valueAt(0), 1);
  EXPECT_EQ(idCol->valueAt(2), 3);
  EXPECT_DOUBLE_EQ(scoreCol->valueAt(1), 2.2);
  EXPECT_EQ(labelCol->valueAt(0).str(), "a");
  EXPECT_EQ(labelCol->valueAt(2).str(), "c");
}

TEST_F(VortexWriterTest, writeLargeDataset) {
  auto path = filePath("large.vrtx");
  auto schema = ROW({"k", "v"}, {BIGINT(), DOUBLE()});

  dwio::common::WriterOptions writerOptions;
  writerOptions.schema = schema;
  writerOptions.memoryPool = leafPool_.get();
  auto sink = std::make_unique<dwio::common::LocalFileSink>(
      path, dwio::common::FileSink::Options{});
  auto writer =
      getWriterFactory(FileFormat::VORTEX)
          ->createWriter(std::move(sink), writerOptions);

  const int numRows = 5000;
  auto data = makeRowVector(
      {"k", "v"},
      {makeFlatVector<int64_t>(numRows, [](auto row) { return row; }),
       makeFlatVector<double>(
           numRows, [](auto row) { return row * 0.01; })});
  writer->write(data);
  writer->close();

  auto reader = openVortexFile(path);
  EXPECT_EQ(reader->numberOfRows(), numRows);
}

TEST_F(VortexWriterTest, writeFlushWrite) {
  auto path = filePath("flush_write.vrtx");
  auto schema = ROW({"a"}, {BIGINT()});

  dwio::common::WriterOptions writerOptions;
  writerOptions.schema = schema;
  writerOptions.memoryPool = leafPool_.get();
  auto sink = std::make_unique<dwio::common::LocalFileSink>(
      path, dwio::common::FileSink::Options{});
  auto writer =
      getWriterFactory(FileFormat::VORTEX)
          ->createWriter(std::move(sink), writerOptions);

  auto batch1 = makeRowVector(
      {"a"}, {makeFlatVector<int64_t>({1, 2, 3})});
  writer->write(batch1);
  writer->flush();

  auto batch2 = makeRowVector(
      {"a"}, {makeFlatVector<int64_t>({4, 5, 6})});
  writer->write(batch2);
  writer->close();

  auto reader = openVortexFile(path);
  EXPECT_EQ(reader->numberOfRows(), 6);
}

TEST_F(VortexWriterTest, writeFileCreated) {
  auto path = filePath("created.vrtx");
  auto schema = ROW({"x"}, {BIGINT()});

  dwio::common::WriterOptions writerOptions;
  writerOptions.schema = schema;
  writerOptions.memoryPool = leafPool_.get();
  auto sink = std::make_unique<dwio::common::LocalFileSink>(
      path, dwio::common::FileSink::Options{});
  auto writer =
      getWriterFactory(FileFormat::VORTEX)
          ->createWriter(std::move(sink), writerOptions);

  auto data = makeRowVector(
      {"x"}, {makeFlatVector<int64_t>({1})});
  writer->write(data);
  writer->close();

  EXPECT_TRUE(std::filesystem::exists(path));
  EXPECT_GT(std::filesystem::file_size(path), 0u);
}

TEST_F(VortexWriterTest, writeAllNullsBatch) {
  auto path = filePath("all_nulls.vrtx");
  auto schema = ROW({"a"}, {BIGINT()});

  dwio::common::WriterOptions writerOptions;
  writerOptions.schema = schema;
  writerOptions.memoryPool = leafPool_.get();
  auto sink = std::make_unique<dwio::common::LocalFileSink>(
      path, dwio::common::FileSink::Options{});
  auto writer =
      getWriterFactory(FileFormat::VORTEX)
          ->createWriter(std::move(sink), writerOptions);

  auto data = makeRowVector(
      {"a"},
      {makeNullableFlatVector<int64_t>(
          {std::nullopt, std::nullopt, std::nullopt})});
  writer->write(data);
  writer->close();

  auto reader = openVortexFile(path);
  EXPECT_EQ(reader->numberOfRows(), 3);

  auto rowReader = reader->createRowReader();
  VectorPtr result;
  EXPECT_EQ(rowReader->next(10, result), 3);

  auto rowResult = std::dynamic_pointer_cast<RowVector>(result);
  auto col = rowResult->childAt(0);
  EXPECT_TRUE(col->isNullAt(0));
  EXPECT_TRUE(col->isNullAt(1));
  EXPECT_TRUE(col->isNullAt(2));
}

TEST_F(VortexWriterTest, writeNullableStringData) {
  auto path = filePath("nullable_str.vrtx");
  auto schema = ROW({"s"}, {VARCHAR()});

  dwio::common::WriterOptions writerOptions;
  writerOptions.schema = schema;
  writerOptions.memoryPool = leafPool_.get();
  auto sink = std::make_unique<dwio::common::LocalFileSink>(
      path, dwio::common::FileSink::Options{});
  auto writer =
      getWriterFactory(FileFormat::VORTEX)
          ->createWriter(std::move(sink), writerOptions);

  auto data = makeRowVector(
      {"s"},
      {makeNullableFlatVector<StringView>(
          {StringView("hello"),
           std::nullopt,
           StringView("world"),
           std::nullopt})});
  writer->write(data);
  writer->close();

  auto reader = openVortexFile(path);
  EXPECT_EQ(reader->numberOfRows(), 4);

  auto rowReader = reader->createRowReader();
  VectorPtr result;
  EXPECT_EQ(rowReader->next(10, result), 4);

  auto rowResult = std::dynamic_pointer_cast<RowVector>(result);
  auto col = rowResult->childAt(0);
  EXPECT_FALSE(col->isNullAt(0));
  EXPECT_TRUE(col->isNullAt(1));
  EXPECT_FALSE(col->isNullAt(2));
  EXPECT_TRUE(col->isNullAt(3));
}

TEST_F(VortexWriterTest, writeNullableDoubleData) {
  auto path = filePath("nullable_double.vrtx");
  auto schema = ROW({"d"}, {DOUBLE()});

  dwio::common::WriterOptions writerOptions;
  writerOptions.schema = schema;
  writerOptions.memoryPool = leafPool_.get();
  auto sink = std::make_unique<dwio::common::LocalFileSink>(
      path, dwio::common::FileSink::Options{});
  auto writer =
      getWriterFactory(FileFormat::VORTEX)
          ->createWriter(std::move(sink), writerOptions);

  auto data = makeRowVector(
      {"d"},
      {makeNullableFlatVector<double>(
          {1.1, std::nullopt, 3.3, std::nullopt, 5.5})});
  writer->write(data);
  writer->close();

  auto reader = openVortexFile(path);
  EXPECT_EQ(reader->numberOfRows(), 5);

  auto rowReader = reader->createRowReader();
  VectorPtr result;
  EXPECT_EQ(rowReader->next(10, result), 5);

  auto rowResult = std::dynamic_pointer_cast<RowVector>(result);
  auto col = rowResult->childAt(0);
  EXPECT_FALSE(col->isNullAt(0));
  EXPECT_TRUE(col->isNullAt(1));
  EXPECT_DOUBLE_EQ(col->asFlatVector<double>()->valueAt(0), 1.1);
  EXPECT_DOUBLE_EQ(col->asFlatVector<double>()->valueAt(4), 5.5);
}

TEST_F(VortexWriterTest, writeInt32Data) {
  auto path = filePath("int32.vrtx");
  auto schema = ROW({"i"}, {INTEGER()});

  dwio::common::WriterOptions writerOptions;
  writerOptions.schema = schema;
  writerOptions.memoryPool = leafPool_.get();
  auto sink = std::make_unique<dwio::common::LocalFileSink>(
      path, dwio::common::FileSink::Options{});
  auto writer =
      getWriterFactory(FileFormat::VORTEX)
          ->createWriter(std::move(sink), writerOptions);

  auto data = makeRowVector(
      {"i"}, {makeFlatVector<int32_t>({-1, 0, 1, 42})});
  writer->write(data);
  writer->close();

  auto reader = openVortexFile(path);
  EXPECT_EQ(reader->numberOfRows(), 4);
}

TEST_F(VortexWriterTest, writeFloatData) {
  auto path = filePath("float.vrtx");
  auto schema = ROW({"f"}, {REAL()});

  dwio::common::WriterOptions writerOptions;
  writerOptions.schema = schema;
  writerOptions.memoryPool = leafPool_.get();
  auto sink = std::make_unique<dwio::common::LocalFileSink>(
      path, dwio::common::FileSink::Options{});
  auto writer =
      getWriterFactory(FileFormat::VORTEX)
          ->createWriter(std::move(sink), writerOptions);

  auto data = makeRowVector(
      {"f"}, {makeFlatVector<float>({1.0f, 2.5f, 3.7f})});
  writer->write(data);
  writer->close();

  auto reader = openVortexFile(path);
  EXPECT_EQ(reader->numberOfRows(), 3);
}

TEST_F(VortexWriterTest, writeSmallIntData) {
  auto path = filePath("int16.vrtx");
  auto schema = ROW({"s"}, {SMALLINT()});

  dwio::common::WriterOptions writerOptions;
  writerOptions.schema = schema;
  writerOptions.memoryPool = leafPool_.get();
  auto sink = std::make_unique<dwio::common::LocalFileSink>(
      path, dwio::common::FileSink::Options{});
  auto writer =
      getWriterFactory(FileFormat::VORTEX)
          ->createWriter(std::move(sink), writerOptions);

  auto data = makeRowVector(
      {"s"}, {makeFlatVector<int16_t>({-32000, 0, 32000})});
  writer->write(data);
  writer->close();

  auto reader = openVortexFile(path);
  EXPECT_EQ(reader->numberOfRows(), 3);
}

// ============================================================================
// Additional writer coverage tests
// ============================================================================

TEST_F(VortexWriterTest, abortThenFree) {
  // Abort explicitly, then let destructor free the writer.
  auto schema = ROW({"a"}, {BIGINT()});
  auto writer = createWriter("abort_free.vrtx", schema);

  auto data = makeRowVector(
      {"a"}, {makeFlatVector<int64_t>({1, 2, 3})});
  writer->write(data);
  writer->abort();
  // Destructor should handle cleanup without double-free.
}

TEST_F(VortexWriterTest, closeAfterAbortThrows) {
  auto schema = ROW({"a"}, {BIGINT()});
  auto writer = createWriter("close_after_abort.vrtx", schema);

  auto data = makeRowVector(
      {"a"}, {makeFlatVector<int64_t>({1, 2, 3})});
  writer->write(data);
  writer->abort();
  EXPECT_THROW(writer->close(), BoltRuntimeError);
}

TEST_F(VortexWriterTest, flushAfterCloseThrows) {
  auto schema = ROW({"a"}, {BIGINT()});
  auto writer = createWriter("flush_after_close.vrtx", schema);

  auto data = makeRowVector(
      {"a"}, {makeFlatVector<int64_t>({1, 2, 3})});
  writer->write(data);
  writer->close();
  EXPECT_THROW(writer->flush(), BoltRuntimeError);
}

TEST_F(VortexWriterTest, flushAfterAbortThrows) {
  auto schema = ROW({"a"}, {BIGINT()});
  auto writer = createWriter("flush_after_abort.vrtx", schema);

  auto data = makeRowVector(
      {"a"}, {makeFlatVector<int64_t>({1, 2, 3})});
  writer->write(data);
  writer->abort();
  EXPECT_THROW(writer->flush(), BoltRuntimeError);
}

TEST_F(VortexWriterTest, writeMultipleBatchesVerifyData) {
  auto path = filePath("multi_batch_verify.vrtx");
  auto schema = ROW({"a"}, {BIGINT()});

  dwio::common::WriterOptions writerOptions;
  writerOptions.schema = schema;
  writerOptions.memoryPool = leafPool_.get();
  auto sink = std::make_unique<dwio::common::LocalFileSink>(
      path, dwio::common::FileSink::Options{});
  auto writer =
      getWriterFactory(FileFormat::VORTEX)
          ->createWriter(std::move(sink), writerOptions);

  // Write 5 batches.
  for (int batch = 0; batch < 5; ++batch) {
    auto data = makeRowVector(
        {"a"},
        {makeFlatVector<int64_t>(
            10, [batch](auto row) { return batch * 10 + row; })});
    writer->write(data);
  }
  writer->close();

  // Verify total row count.
  auto reader = openVortexFile(path);
  EXPECT_EQ(reader->numberOfRows(), 50);

  auto rowReader = reader->createRowReader();
  VectorPtr result;
  uint64_t totalRead = 0;
  while (auto rows = rowReader->next(1000, result)) {
    totalRead += rows;
  }
  EXPECT_EQ(totalRead, 50);
}

TEST_F(VortexWriterTest, writeLargeMultiColumnDataset) {
  auto path = filePath("large_multi.vrtx");
  auto schema = ROW(
      {"id", "score", "flag", "label"},
      {BIGINT(), DOUBLE(), BOOLEAN(), VARCHAR()});

  dwio::common::WriterOptions writerOptions;
  writerOptions.schema = schema;
  writerOptions.memoryPool = leafPool_.get();
  auto sink = std::make_unique<dwio::common::LocalFileSink>(
      path, dwio::common::FileSink::Options{});
  auto writer =
      getWriterFactory(FileFormat::VORTEX)
          ->createWriter(std::move(sink), writerOptions);

  const int numRows = 1000;
  std::vector<std::string> labels;
  for (int i = 0; i < numRows; ++i) {
    labels.push_back("label_" + std::to_string(i % 100));
  }

  auto data = makeRowVector(
      {"id", "score", "flag", "label"},
      {makeFlatVector<int64_t>(numRows, [](auto row) { return row; }),
       makeFlatVector<double>(numRows, [](auto row) { return row * 0.1; }),
       makeFlatVector<bool>(numRows, [](auto row) { return row % 3 == 0; }),
       makeFlatVector<StringView>(numRows, [&labels](auto row) {
         return StringView(labels[row]);
       })});
  writer->write(data);
  writer->close();

  auto reader = openVortexFile(path);
  EXPECT_EQ(reader->numberOfRows(), numRows);

  auto rowType = reader->rowType();
  EXPECT_EQ(rowType->size(), 4);
}

TEST_F(VortexWriterTest, writeNullableAllTypes) {
  auto path = filePath("nullable_all.vrtx");
  auto schema = ROW({"i", "d", "b"}, {BIGINT(), DOUBLE(), BOOLEAN()});

  dwio::common::WriterOptions writerOptions;
  writerOptions.schema = schema;
  writerOptions.memoryPool = leafPool_.get();
  auto sink = std::make_unique<dwio::common::LocalFileSink>(
      path, dwio::common::FileSink::Options{});
  auto writer =
      getWriterFactory(FileFormat::VORTEX)
          ->createWriter(std::move(sink), writerOptions);

  auto data = makeRowVector(
      {"i", "d", "b"},
      {makeNullableFlatVector<int64_t>(
           {1, std::nullopt, 3, std::nullopt}),
       makeNullableFlatVector<double>(
           {1.1, 2.2, std::nullopt, 4.4}),
       makeNullableFlatVector<bool>(
           {true, std::nullopt, false, std::nullopt})});
  writer->write(data);
  writer->close();

  auto reader = openVortexFile(path);
  EXPECT_EQ(reader->numberOfRows(), 4);

  auto rowReader = reader->createRowReader();
  VectorPtr result;
  EXPECT_EQ(rowReader->next(10, result), 4);

  auto rowResult = std::dynamic_pointer_cast<RowVector>(result);
  // Check int64 nulls.
  EXPECT_FALSE(rowResult->childAt(0)->isNullAt(0));
  EXPECT_TRUE(rowResult->childAt(0)->isNullAt(1));
  // Check double nulls.
  EXPECT_FALSE(rowResult->childAt(1)->isNullAt(0));
  EXPECT_TRUE(rowResult->childAt(1)->isNullAt(2));
  // Check bool nulls.
  EXPECT_FALSE(rowResult->childAt(2)->isNullAt(0));
  EXPECT_TRUE(rowResult->childAt(2)->isNullAt(1));
}

TEST_F(VortexWriterTest, writeConstantValues) {
  // All same values — tests Vortex's encoding (likely RLE/constant).
  auto path = filePath("constant.vrtx");
  auto schema = ROW({"a"}, {BIGINT()});

  dwio::common::WriterOptions writerOptions;
  writerOptions.schema = schema;
  writerOptions.memoryPool = leafPool_.get();
  auto sink = std::make_unique<dwio::common::LocalFileSink>(
      path, dwio::common::FileSink::Options{});
  auto writer =
      getWriterFactory(FileFormat::VORTEX)
          ->createWriter(std::move(sink), writerOptions);

  auto data = makeRowVector(
      {"a"}, {makeFlatVector<int64_t>(200, [](auto) { return 999; })});
  writer->write(data);
  writer->close();

  auto reader = openVortexFile(path);
  EXPECT_EQ(reader->numberOfRows(), 200);

  auto rowReader = reader->createRowReader();
  VectorPtr result;
  EXPECT_EQ(rowReader->next(1000, result), 200);

  auto rowResult = std::dynamic_pointer_cast<RowVector>(result);
  auto col = rowResult->childAt(0)->asFlatVector<int64_t>();
  for (int i = 0; i < 200; ++i) {
    EXPECT_EQ(col->valueAt(i), 999);
  }
}

TEST_F(VortexWriterTest, writeExtremeInt64Values) {
  auto path = filePath("extreme_int64.vrtx");
  auto schema = ROW({"v"}, {BIGINT()});

  dwio::common::WriterOptions writerOptions;
  writerOptions.schema = schema;
  writerOptions.memoryPool = leafPool_.get();
  auto sink = std::make_unique<dwio::common::LocalFileSink>(
      path, dwio::common::FileSink::Options{});
  auto writer =
      getWriterFactory(FileFormat::VORTEX)
          ->createWriter(std::move(sink), writerOptions);

  auto data = makeRowVector(
      {"v"},
      {makeFlatVector<int64_t>(
          {std::numeric_limits<int64_t>::min(),
           -1,
           0,
           1,
           std::numeric_limits<int64_t>::max()})});
  writer->write(data);
  writer->close();

  auto reader = openVortexFile(path);
  EXPECT_EQ(reader->numberOfRows(), 5);

  auto rowReader = reader->createRowReader();
  VectorPtr result;
  EXPECT_EQ(rowReader->next(10, result), 5);

  auto rowResult = std::dynamic_pointer_cast<RowVector>(result);
  auto col = rowResult->childAt(0)->asFlatVector<int64_t>();
  EXPECT_EQ(col->valueAt(0), std::numeric_limits<int64_t>::min());
  EXPECT_EQ(col->valueAt(4), std::numeric_limits<int64_t>::max());
}

TEST_F(VortexWriterTest, writeSpecialDoubleValues) {
  auto path = filePath("special_doubles.vrtx");
  auto schema = ROW({"d"}, {DOUBLE()});

  dwio::common::WriterOptions writerOptions;
  writerOptions.schema = schema;
  writerOptions.memoryPool = leafPool_.get();
  auto sink = std::make_unique<dwio::common::LocalFileSink>(
      path, dwio::common::FileSink::Options{});
  auto writer =
      getWriterFactory(FileFormat::VORTEX)
          ->createWriter(std::move(sink), writerOptions);

  auto data = makeRowVector(
      {"d"},
      {makeFlatVector<double>(
          {0.0,
           -0.0,
           std::numeric_limits<double>::min(),
           std::numeric_limits<double>::max(),
           1e-300,
           1e300})});
  writer->write(data);
  writer->close();

  auto reader = openVortexFile(path);
  EXPECT_EQ(reader->numberOfRows(), 6);
}

TEST_F(VortexWriterTest, writeThenReadBackStrings) {
  auto path = filePath("strings_rt.vrtx");
  auto schema = ROW({"s"}, {VARCHAR()});

  dwio::common::WriterOptions writerOptions;
  writerOptions.schema = schema;
  writerOptions.memoryPool = leafPool_.get();
  auto sink = std::make_unique<dwio::common::LocalFileSink>(
      path, dwio::common::FileSink::Options{});
  auto writer =
      getWriterFactory(FileFormat::VORTEX)
          ->createWriter(std::move(sink), writerOptions);

  std::string longStr(500, 'z');
  auto data = makeRowVector(
      {"s"},
      {makeFlatVector<StringView>(
          {StringView(""), StringView("hello"), StringView(longStr)})});
  writer->write(data);
  writer->close();

  auto reader = openVortexFile(path);
  EXPECT_EQ(reader->numberOfRows(), 3);

  auto rowReader = reader->createRowReader();
  VectorPtr result;
  EXPECT_EQ(rowReader->next(10, result), 3);

  auto rowResult = std::dynamic_pointer_cast<RowVector>(result);
  auto col = rowResult->childAt(0)->asFlatVector<StringView>();
  EXPECT_EQ(col->valueAt(0).str(), "");
  EXPECT_EQ(col->valueAt(1).str(), "hello");
  EXPECT_EQ(col->valueAt(2).str(), longStr);
}
