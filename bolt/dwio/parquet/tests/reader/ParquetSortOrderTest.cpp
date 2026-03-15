/*
 * Copyright (c) ByteDance Ltd. and/or its affiliates.
 * SPDX-License-Identifier: Apache-2.0
 */

#include <folly/init/Init.h>

#include "bolt/common/base/SortOrderMetadata.h"
#include "bolt/common/base/tests/GTestUtils.h"
#include "bolt/dwio/common/tests/utils/DataFiles.h"
#include "bolt/dwio/parquet/RegisterParquetReader.h"
#include "bolt/dwio/parquet/arrow/Metadata.h"
#include "bolt/dwio/parquet/arrow/Properties.h"
#include "bolt/dwio/parquet/arrow/Types.h"
#include "bolt/dwio/parquet/arrow/Writer.h"
#include "bolt/dwio/parquet/reader/Metadata.h"
#include "bolt/dwio/parquet/reader/SortOrderInfo.h"
#include "bolt/dwio/parquet/reader/ParquetReader.h"
#include "bolt/dwio/parquet/writer/Writer.h"
#include "bolt/exec/tests/utils/AssertQueryBuilder.h"
#include "bolt/exec/tests/utils/Cursor.h"
#include "bolt/exec/tests/utils/HiveConnectorTestBase.h"
#include "bolt/exec/tests/utils/PlanBuilder.h"
#include "bolt/functions/prestosql/window/WindowFunctionsRegistration.h"
#include "bolt/vector/ComplexVector.h"

using namespace bytedance::bolt;
using namespace bytedance::bolt::exec;
using namespace bytedance::bolt::exec::test;
using namespace bytedance::bolt::parquet;
using ArrowSortingColumn = bytedance::bolt::parquet::arrow::SortingColumn;

namespace {
/// Helper: create a SortingColumn for the arrow parquet API.
ArrowSortingColumn makeSortingColumn(
    int32_t columnIdx,
    bool descending = false,
    bool nullsFirst = false) {
  ArrowSortingColumn sc;
  sc.column_idx = columnIdx;
  sc.descending = descending;
  sc.nulls_first = nullsFirst;
  return sc;
}
} // namespace

/// Comprehensive TDD tests for leveraging parquet sorting_columns metadata
/// to optimize query execution (sort elimination, merge optimization,
/// streaming aggregation, TopN→Limit, Window streaming, MergeJoin).
///
/// Test parquet file scenarios:
///   A: Globally sorted (all RGs sorted, data sorted across RGs)
///   B: Each RG sorted individually (not globally sorted)
///   C: One RG sorted, rest unsorted
///   D: No RGs sorted
class ParquetSortOrderTest : public HiveConnectorTestBase {
 protected:
  using OperatorTestBase::assertQuery;

  static constexpr int kRowsPerRowGroup = 100;
  static constexpr int kNumRowGroups = 3;

  void SetUp() override {
    registerParquetReaderFactory();
    window::prestosql::registerAllWindowFunctions();

    auto hiveConnector =
        connector::getConnectorFactory(connector::kHiveConnectorName)
            ->newConnector(
                kHiveConnectorId,
                std::make_shared<config::ConfigBase>(
                    std::unordered_map<std::string, std::string>()));
    connector::registerConnector(hiveConnector);

    createTestFiles();
  }

  void TearDown() override {
    // Release all RowVectors before base class destroys memory pools.
    globalSortedData_.clear();
    perRgSortedData_.clear();
    oneSortedData_.clear();
    unsortedData_.clear();
    HiveConnectorTestBase::TearDown();
  }

  /// Schema used by all test files: (sort_key BIGINT, value INTEGER).
  static RowTypePtr testSchema() {
    return ROW({"sort_key", "value"}, {BIGINT(), INTEGER()});
  }

  /// Write a parquet file using bolt's Writer API.
  /// Each RowVectorPtr in 'rowGroups' becomes a separate row group.
  /// Optionally annotates row groups with sorting_columns metadata.
  void writeParquetFile(
      const std::string& path,
      const std::vector<RowVectorPtr>& rowGroups,
      const std::vector<ArrowSortingColumn>& sortingColumns = {}) {
    ASSERT_GT(rowGroups.size(), 0);
    auto writeFile = std::make_unique<LocalWriteFile>(path, true, false);
    auto sink = std::make_unique<dwio::common::WriteFileSink>(
        std::move(writeFile), path);

    WriterOptions options;
    auto childPool =
        rootPool_->addAggregateChild("ParquetSortOrderTest.Writer");
    options.memoryPool = childPool.get();
    options.sortingColumns = sortingColumns;
    // Use a flush policy with very small row group to force boundaries.
    options.flushPolicyFactory = [&]() {
      return std::make_unique<DefaultFlushPolicy>(
          kRowsPerRowGroup, 128 * 1024 * 1024);
    };

    auto writer = std::make_unique<Writer>(
        std::move(sink), options, asRowType(rowGroups[0]->type()));

    for (const auto& rg : rowGroups) {
      writer->write(rg);
      writer->flush();
    }
    writer->close();
    writer.reset(); // Release writer memory before childPool goes out of scope.
  }

  /// Create all 4 test scenario files.
  void createTestFiles() {
    auto schema = testSchema();

    // Scenario A: Globally sorted.
    // RG0: sort_key=[1..100], RG1: sort_key=[101..200], RG2: sort_key=[201..300]
    {
      std::vector<RowVectorPtr> rowGroups;
      for (int rg = 0; rg < kNumRowGroups; ++rg) {
        std::vector<int64_t> sortKeys(kRowsPerRowGroup);
        std::vector<int32_t> values(kRowsPerRowGroup);
        for (int i = 0; i < kRowsPerRowGroup; ++i) {
          sortKeys[i] = rg * kRowsPerRowGroup + i + 1;
          values[i] = (rg * kRowsPerRowGroup + i) * 10;
        }
        rowGroups.push_back(makeRowVector(
            {"sort_key", "value"},
            {makeFlatVector<int64_t>(sortKeys),
             makeFlatVector<int32_t>(values)}));
      }
      globalSortedFile_ = TempFilePath::create();
      // sort_key (column 0) ascending, nulls last.
      writeParquetFile(
          globalSortedFile_->getPath(),
          rowGroups,
          {makeSortingColumn(0, /*descending=*/false, /*nullsFirst=*/false)});
      globalSortedData_ = rowGroups;
    }

    // Scenario B: Each RG individually sorted, but not globally.
    // RG0: sort_key=[30,50,70,...], RG1: sort_key=[10,40,90,...],
    // RG2: sort_key=[20,60,80,...]
    {
      std::vector<RowVectorPtr> rowGroups;
      // Three non-overlapping-in-a-interleaved-way sorted sequences.
      std::vector<std::vector<int64_t>> rgKeys = {
          {}, {}, {}};
      // Build interleaved sorted data per RG.
      for (int i = 0; i < kRowsPerRowGroup; ++i) {
        rgKeys[0].push_back(i * 3 + 3); // 3, 6, 9, 12, ...
        rgKeys[1].push_back(i * 3 + 1); // 1, 4, 7, 10, ...
        rgKeys[2].push_back(i * 3 + 2); // 2, 5, 8, 11, ...
      }
      for (int rg = 0; rg < kNumRowGroups; ++rg) {
        std::vector<int32_t> values(kRowsPerRowGroup);
        for (int i = 0; i < kRowsPerRowGroup; ++i) {
          values[i] = rgKeys[rg][i] * 10;
        }
        rowGroups.push_back(makeRowVector(
            {"sort_key", "value"},
            {makeFlatVector<int64_t>(rgKeys[rg]),
             makeFlatVector<int32_t>(values)}));
      }
      perRgSortedFile_ = TempFilePath::create();
      writeParquetFile(
          perRgSortedFile_->getPath(),
          rowGroups,
          {makeSortingColumn(0, /*descending=*/false, /*nullsFirst=*/false)});
      perRgSortedData_ = rowGroups;
    }

    // Scenario C: Only RG0 sorted, RG1 and RG2 unsorted.
    {
      std::vector<RowVectorPtr> rowGroups;
      // RG0: sorted
      {
        std::vector<int64_t> sortKeys(kRowsPerRowGroup);
        std::vector<int32_t> values(kRowsPerRowGroup);
        for (int i = 0; i < kRowsPerRowGroup; ++i) {
          sortKeys[i] = i + 1;
          values[i] = i * 10;
        }
        rowGroups.push_back(makeRowVector(
            {"sort_key", "value"},
            {makeFlatVector<int64_t>(sortKeys),
             makeFlatVector<int32_t>(values)}));
      }
      // RG1, RG2: unsorted (reversed)
      for (int rg = 1; rg < kNumRowGroups; ++rg) {
        std::vector<int64_t> sortKeys(kRowsPerRowGroup);
        std::vector<int32_t> values(kRowsPerRowGroup);
        for (int i = 0; i < kRowsPerRowGroup; ++i) {
          sortKeys[i] = rg * kRowsPerRowGroup + (kRowsPerRowGroup - i);
          values[i] = sortKeys[i] * 10;
        }
        rowGroups.push_back(makeRowVector(
            {"sort_key", "value"},
            {makeFlatVector<int64_t>(sortKeys),
             makeFlatVector<int32_t>(values)}));
      }
      oneSortedFile_ = TempFilePath::create();
      writeParquetFile(oneSortedFile_->getPath(), rowGroups);
      oneSortedData_ = rowGroups;
    }

    // Scenario D: No RGs sorted (all data reversed).
    {
      std::vector<RowVectorPtr> rowGroups;
      for (int rg = 0; rg < kNumRowGroups; ++rg) {
        std::vector<int64_t> sortKeys(kRowsPerRowGroup);
        std::vector<int32_t> values(kRowsPerRowGroup);
        for (int i = 0; i < kRowsPerRowGroup; ++i) {
          sortKeys[i] = (rg + 1) * kRowsPerRowGroup - i;
          values[i] = sortKeys[i] * 10;
        }
        rowGroups.push_back(makeRowVector(
            {"sort_key", "value"},
            {makeFlatVector<int64_t>(sortKeys),
             makeFlatVector<int32_t>(values)}));
      }
      unsortedFile_ = TempFilePath::create();
      writeParquetFile(unsortedFile_->getPath(), rowGroups);
      unsortedData_ = rowGroups;
    }
  }

  std::shared_ptr<connector::ConnectorSplit> makeSplit(
      const std::string& filePath) {
    return makeHiveConnectorSplits(
        filePath, 1, dwio::common::FileFormat::PARQUET)[0];
  }

  /// Helper to load a scenario file and register with DuckDB for validation.
  void loadScenario(
      const std::shared_ptr<TempFilePath>& file,
      const std::vector<RowVectorPtr>& data) {
    splits_ = {makeSplit(file->getPath())};
    rowType_ = testSchema();
    createDuckDbTable(data);
  }

  // Plan state for assertQuery.
  RowTypePtr rowType_;
  std::vector<std::shared_ptr<connector::ConnectorSplit>> splits_;

  // Test file paths and data for each scenario.
  std::shared_ptr<TempFilePath> globalSortedFile_;
  std::vector<RowVectorPtr> globalSortedData_;

  std::shared_ptr<TempFilePath> perRgSortedFile_;
  std::vector<RowVectorPtr> perRgSortedData_;

  std::shared_ptr<TempFilePath> oneSortedFile_;
  std::vector<RowVectorPtr> oneSortedData_;

  std::shared_ptr<TempFilePath> unsortedFile_;
  std::vector<RowVectorPtr> unsortedData_;
};

// ===========================================================================
// Layer 0: RowVector Sort Order Metadata
// ===========================================================================

TEST_F(ParquetSortOrderTest, RowVectorSortMetadata_DefaultEmpty) {
  auto vector = makeRowVector(
      {"sort_key", "value"},
      {makeFlatVector<int64_t>({1, 2, 3}), makeFlatVector<int32_t>({10, 20, 30})});
  // By default, RowVector should have no sort order metadata.
  EXPECT_FALSE(vector->sortOrder().has_value());
}

TEST_F(ParquetSortOrderTest, RowVectorSortMetadata_SetAndGet) {
  auto vector = makeRowVector(
      {"sort_key", "value"},
      {makeFlatVector<int64_t>({1, 2, 3}), makeFlatVector<int32_t>({10, 20, 30})});

  SortOrderMetadata metadata;
  metadata.sortKeys = {{0, true, false}}; // column 0, ascending, nulls last
  metadata.scope = SortOrderMetadata::Scope::kGlobal;

  vector->setSortOrder(metadata);

  ASSERT_TRUE(vector->sortOrder().has_value());
  EXPECT_EQ(vector->sortOrder()->scope, SortOrderMetadata::Scope::kGlobal);
  EXPECT_EQ(vector->sortOrder()->sortKeys.size(), 1);
  EXPECT_EQ(vector->sortOrder()->sortKeys[0].columnIndex, 0);
  EXPECT_TRUE(vector->sortOrder()->sortKeys[0].ascending);
  EXPECT_FALSE(vector->sortOrder()->sortKeys[0].nullsFirst);

  // Test kLocal scope.
  metadata.scope = SortOrderMetadata::Scope::kLocal;
  vector->setSortOrder(metadata);
  EXPECT_EQ(vector->sortOrder()->scope, SortOrderMetadata::Scope::kLocal);
}

TEST_F(ParquetSortOrderTest, RowVectorSortMetadata_SlicePreserves) {
  auto vector = makeRowVector(
      {"sort_key", "value"},
      {makeFlatVector<int64_t>({1, 2, 3, 4, 5}),
       makeFlatVector<int32_t>({10, 20, 30, 40, 50})});

  SortOrderMetadata metadata;
  metadata.sortKeys = {{0, true, false}};
  metadata.scope = SortOrderMetadata::Scope::kGlobal;
  vector->setSortOrder(metadata);

  auto sliced = std::dynamic_pointer_cast<RowVector>(vector->slice(1, 3));
  ASSERT_NE(sliced, nullptr);
  // Slicing a sorted vector produces a still-sorted sub-range.
  ASSERT_TRUE(sliced->sortOrder().has_value());
  EXPECT_EQ(sliced->sortOrder()->scope, SortOrderMetadata::Scope::kGlobal);
  EXPECT_EQ(sliced->sortOrder()->sortKeys, metadata.sortKeys);
}

TEST_F(ParquetSortOrderTest, RowVectorSortMetadata_CopyClears) {
  auto src = makeRowVector(
      {"sort_key", "value"},
      {makeFlatVector<int64_t>({1, 2, 3}), makeFlatVector<int32_t>({10, 20, 30})});

  SortOrderMetadata metadata;
  metadata.sortKeys = {{0, true, false}};
  metadata.scope = SortOrderMetadata::Scope::kGlobal;
  src->setSortOrder(metadata);

  auto dst = makeRowVector(
      {"sort_key", "value"},
      {makeFlatVector<int64_t>({0, 0, 0}), makeFlatVector<int32_t>({0, 0, 0})});

  // Copy into dst from src in arbitrary order — this should not propagate
  // sort metadata since copy can reorder rows.
  dst->copy(src.get(), 0, 2, 1); // copy row 2 from src to row 0 of dst
  EXPECT_FALSE(dst->sortOrder().has_value());
}

// ===========================================================================
// Layer 1: Bolt Metadata Wrapper — RowGroupMetaDataPtr::sortingColumns()
// ===========================================================================

TEST_F(ParquetSortOrderTest, RowGroupMetadataSortingColumns_GloballySorted) {
  // Read Scenario A file and verify sorting_columns metadata is accessible
  // through bolt's RowGroupMetaDataPtr.
  auto pool = memory::memoryManager()->addLeafPool();
  dwio::common::ReaderOptions readerOpts{pool.get()};
  auto reader = std::make_unique<ParquetReader>(
      std::make_unique<dwio::common::BufferedInput>(
          std::make_shared<LocalReadFile>(globalSortedFile_->getPath()),
          readerOpts.getMemoryPool()),
      readerOpts);

  auto fileMetaData = reader->fileMetaData();
  ASSERT_EQ(fileMetaData.numRowGroups(), kNumRowGroups);

  for (int i = 0; i < kNumRowGroups; ++i) {
    auto rgMeta = fileMetaData.rowGroup(i);
    auto sortingCols = rgMeta.sortingColumns();
    ASSERT_EQ(sortingCols.size(), 1) << "RG " << i;
    EXPECT_EQ(sortingCols[0].columnIndex, 0);
    EXPECT_TRUE(sortingCols[0].ascending);
    EXPECT_FALSE(sortingCols[0].nullsFirst);
  }
}

TEST_F(ParquetSortOrderTest, RowGroupMetadataSortingColumns_IndividuallySorted) {
  auto pool = memory::memoryManager()->addLeafPool();
  dwio::common::ReaderOptions readerOpts{pool.get()};
  auto reader = std::make_unique<ParquetReader>(
      std::make_unique<dwio::common::BufferedInput>(
          std::make_shared<LocalReadFile>(perRgSortedFile_->getPath()),
          readerOpts.getMemoryPool()),
      readerOpts);

  auto fileMetaData = reader->fileMetaData();
  ASSERT_EQ(fileMetaData.numRowGroups(), kNumRowGroups);

  // All row groups should have sorting_columns metadata.
  for (int i = 0; i < kNumRowGroups; ++i) {
    auto rgMeta = fileMetaData.rowGroup(i);
    auto sortingCols = rgMeta.sortingColumns();
    ASSERT_EQ(sortingCols.size(), 1) << "RG " << i;
    EXPECT_EQ(sortingCols[0].columnIndex, 0);
    EXPECT_TRUE(sortingCols[0].ascending);
  }
}

TEST_F(ParquetSortOrderTest, RowGroupMetadataSortingColumns_OneSorted) {
  auto pool = memory::memoryManager()->addLeafPool();
  dwio::common::ReaderOptions readerOpts{pool.get()};
  auto reader = std::make_unique<ParquetReader>(
      std::make_unique<dwio::common::BufferedInput>(
          std::make_shared<LocalReadFile>(oneSortedFile_->getPath()),
          readerOpts.getMemoryPool()),
      readerOpts);

  auto fileMetaData = reader->fileMetaData();
  // oneSortedFile_ was written without sorting_columns metadata.
  for (int i = 0; i < fileMetaData.numRowGroups(); ++i) {
    auto rgMeta = fileMetaData.rowGroup(i);
    EXPECT_TRUE(rgMeta.sortingColumns().empty()) << "RG " << i;
  }
}

TEST_F(ParquetSortOrderTest, RowGroupMetadataSortingColumns_NoneSorted) {
  auto pool = memory::memoryManager()->addLeafPool();
  dwio::common::ReaderOptions readerOpts{pool.get()};
  auto reader = std::make_unique<ParquetReader>(
      std::make_unique<dwio::common::BufferedInput>(
          std::make_shared<LocalReadFile>(unsortedFile_->getPath()),
          readerOpts.getMemoryPool()),
      readerOpts);

  auto fileMetaData = reader->fileMetaData();
  // unsortedFile_ was written without sorting_columns metadata.
  for (int i = 0; i < fileMetaData.numRowGroups(); ++i) {
    auto rgMeta = fileMetaData.rowGroup(i);
    EXPECT_TRUE(rgMeta.sortingColumns().empty()) << "RG " << i;
  }
}

// ===========================================================================
// Layer 2: File-Level Sort Order — getFileSortOrder()
// ===========================================================================

TEST_F(ParquetSortOrderTest, FileSortOrder_GloballySorted) {
  auto pool = memory::memoryManager()->addLeafPool();
  dwio::common::ReaderOptions readerOpts{pool.get()};
  auto reader = std::make_unique<ParquetReader>(
      std::make_unique<dwio::common::BufferedInput>(
          std::make_shared<LocalReadFile>(globalSortedFile_->getPath()),
          readerOpts.getMemoryPool()),
      readerOpts);
  auto fileMetaData = reader->fileMetaData();
  auto sortOrder = getFileSortOrder(fileMetaData);
  ASSERT_EQ(sortOrder.size(), 1);
  EXPECT_EQ(sortOrder[0].columnIndex, 0);
  EXPECT_TRUE(sortOrder[0].ascending);
  EXPECT_FALSE(sortOrder[0].nullsFirst);
}

TEST_F(ParquetSortOrderTest, FileSortOrder_IndividuallySorted) {
  // All row groups have same sorting_columns → returns sort order.
  auto pool = memory::memoryManager()->addLeafPool();
  dwio::common::ReaderOptions readerOpts{pool.get()};
  auto reader = std::make_unique<ParquetReader>(
      std::make_unique<dwio::common::BufferedInput>(
          std::make_shared<LocalReadFile>(perRgSortedFile_->getPath()),
          readerOpts.getMemoryPool()),
      readerOpts);
  auto fileMetaData = reader->fileMetaData();
  auto sortOrder = getFileSortOrder(fileMetaData);
  ASSERT_EQ(sortOrder.size(), 1);
  EXPECT_EQ(sortOrder[0].columnIndex, 0);
  EXPECT_TRUE(sortOrder[0].ascending);
}

TEST_F(ParquetSortOrderTest, FileSortOrder_OneSorted) {
  auto pool = memory::memoryManager()->addLeafPool();
  dwio::common::ReaderOptions readerOpts{pool.get()};
  auto reader = std::make_unique<ParquetReader>(
      std::make_unique<dwio::common::BufferedInput>(
          std::make_shared<LocalReadFile>(oneSortedFile_->getPath()),
          readerOpts.getMemoryPool()),
      readerOpts);
  auto fileMetaData = reader->fileMetaData();
  auto sortOrder = getFileSortOrder(fileMetaData);
  EXPECT_TRUE(sortOrder.empty());
}

TEST_F(ParquetSortOrderTest, FileSortOrder_NoneSorted) {
  auto pool = memory::memoryManager()->addLeafPool();
  dwio::common::ReaderOptions readerOpts{pool.get()};
  auto reader = std::make_unique<ParquetReader>(
      std::make_unique<dwio::common::BufferedInput>(
          std::make_shared<LocalReadFile>(unsortedFile_->getPath()),
          readerOpts.getMemoryPool()),
      readerOpts);
  auto fileMetaData = reader->fileMetaData();
  auto sortOrder = getFileSortOrder(fileMetaData);
  EXPECT_TRUE(sortOrder.empty());
}

// ===========================================================================
// Layer 3: TableScan Attaches Sort Metadata to RowVector
// ===========================================================================

TEST_F(ParquetSortOrderTest, TableScan_AttachesSortMetadata_GloballySorted) {
  loadScenario(globalSortedFile_, globalSortedData_);
  auto plan = PlanBuilder().tableScan(testSchema()).planNode();
  CursorParameters params;
  params.planNode = plan;
  params.maxDrivers = 1;
  params.copyResult = false;
  auto cursor = TaskCursor::create(params);
  for (auto& split : splits_) {
    cursor->task()->addSplit(
        "0", exec::Split(std::shared_ptr(split)));
  }
  cursor->task()->noMoreSplits("0");
  bool found = false;
  while (cursor->moveNext()) {
    auto* batch = cursor->current().get();
    if (batch->size() > 0) {
      ASSERT_TRUE(batch->sortOrder().has_value())
          << "Sort metadata missing on output batch";
      EXPECT_EQ(batch->sortOrder()->scope, SortOrderMetadata::Scope::kGlobal);
      ASSERT_EQ(batch->sortOrder()->sortKeys.size(), 1);
      EXPECT_EQ(batch->sortOrder()->sortKeys[0].columnIndex, 0);
      EXPECT_TRUE(batch->sortOrder()->sortKeys[0].ascending);
      EXPECT_FALSE(batch->sortOrder()->sortKeys[0].nullsFirst);
      found = true;
    }
  }
  ASSERT_TRUE(found) << "No non-empty batches returned";
}

TEST_F(ParquetSortOrderTest, TableScan_AttachesSortMetadata_IndividuallySorted) {
  loadScenario(perRgSortedFile_, perRgSortedData_);
  auto plan = PlanBuilder().tableScan(testSchema()).planNode();
  CursorParameters params;
  params.planNode = plan;
  params.maxDrivers = 1;
  params.copyResult = false;
  auto cursor = TaskCursor::create(params);
  for (auto& split : splits_) {
    cursor->task()->addSplit(
        "0", exec::Split(std::shared_ptr(split)));
  }
  cursor->task()->noMoreSplits("0");
  bool found = false;
  while (cursor->moveNext()) {
    auto* batch = cursor->current().get();
    if (batch->size() > 0) {
      ASSERT_TRUE(batch->sortOrder().has_value());
      EXPECT_EQ(batch->sortOrder()->scope, SortOrderMetadata::Scope::kGlobal);
      found = true;
    }
  }
  ASSERT_TRUE(found);
}

TEST_F(ParquetSortOrderTest, TableScan_NoMetadata_OneSorted) {
  loadScenario(oneSortedFile_, oneSortedData_);
  auto plan = PlanBuilder().tableScan(testSchema()).planNode();
  CursorParameters params;
  params.planNode = plan;
  params.maxDrivers = 1;
  params.copyResult = false;
  auto cursor = TaskCursor::create(params);
  for (auto& split : splits_) {
    cursor->task()->addSplit(
        "0", exec::Split(std::shared_ptr(split)));
  }
  cursor->task()->noMoreSplits("0");
  while (cursor->moveNext()) {
    auto* batch = cursor->current().get();
    if (batch->size() > 0) {
      EXPECT_FALSE(batch->sortOrder().has_value());
    }
  }
}

TEST_F(ParquetSortOrderTest, TableScan_NoMetadata_NoneSorted) {
  loadScenario(unsortedFile_, unsortedData_);
  auto plan = PlanBuilder().tableScan(testSchema()).planNode();
  CursorParameters params;
  params.planNode = plan;
  params.maxDrivers = 1;
  params.copyResult = false;
  auto cursor = TaskCursor::create(params);
  for (auto& split : splits_) {
    cursor->task()->addSplit(
        "0", exec::Split(std::shared_ptr(split)));
  }
  cursor->task()->noMoreSplits("0");
  while (cursor->moveNext()) {
    auto* batch = cursor->current().get();
    if (batch->size() > 0) {
      EXPECT_FALSE(batch->sortOrder().has_value());
    }
  }
}

// ===========================================================================
// Layer 3.5: Operator Sort Order Propagation
// ===========================================================================

TEST_F(ParquetSortOrderTest, FilterPreservesSortOrder) {
  loadScenario(globalSortedFile_, globalSortedData_);
  auto plan = PlanBuilder()
                  .tableScan(testSchema())
                  .filter("sort_key > 50")
                  .planNode();
  CursorParameters params;
  params.planNode = plan;
  params.maxDrivers = 1;
  params.copyResult = false;
  auto cursor = TaskCursor::create(params);
  for (auto& split : splits_) {
    cursor->task()->addSplit(
        "0", exec::Split(std::shared_ptr(split)));
  }
  cursor->task()->noMoreSplits("0");
  bool found = false;
  while (cursor->moveNext()) {
    auto* batch = cursor->current().get();
    if (batch->size() > 0) {
      ASSERT_TRUE(batch->sortOrder().has_value())
          << "Filter should preserve sort order metadata";
      EXPECT_EQ(batch->sortOrder()->scope, SortOrderMetadata::Scope::kGlobal);
      ASSERT_EQ(batch->sortOrder()->sortKeys.size(), 1);
      EXPECT_TRUE(batch->sortOrder()->sortKeys[0].ascending);
      found = true;
    }
  }
  ASSERT_TRUE(found);
}

TEST_F(ParquetSortOrderTest, FilterProjectPreservesSortOrder) {
  loadScenario(globalSortedFile_, globalSortedData_);
  // Project both columns plus a computed column; sort key (sort_key) survives.
  auto plan = PlanBuilder()
                  .tableScan(testSchema())
                  .project({"sort_key", "value + 1 AS value_plus"})
                  .planNode();
  CursorParameters params;
  params.planNode = plan;
  params.maxDrivers = 1;
  params.copyResult = false;
  auto cursor = TaskCursor::create(params);
  for (auto& split : splits_) {
    cursor->task()->addSplit(
        "0", exec::Split(std::shared_ptr(split)));
  }
  cursor->task()->noMoreSplits("0");
  bool found = false;
  while (cursor->moveNext()) {
    auto* batch = cursor->current().get();
    if (batch->size() > 0) {
      ASSERT_TRUE(batch->sortOrder().has_value())
          << "Projection retaining sort key should preserve sort order";
      EXPECT_EQ(batch->sortOrder()->scope, SortOrderMetadata::Scope::kGlobal);
      // sort_key is output column 0 in the projection
      ASSERT_EQ(batch->sortOrder()->sortKeys.size(), 1);
      EXPECT_EQ(batch->sortOrder()->sortKeys[0].columnIndex, 0);
      EXPECT_TRUE(batch->sortOrder()->sortKeys[0].ascending);
      found = true;
    }
  }
  ASSERT_TRUE(found);
}

TEST_F(ParquetSortOrderTest, ProjectPreservesSortOrder_KeyRetained) {
  loadScenario(globalSortedFile_, globalSortedData_);
  // Project just sort_key — sort metadata should still be present.
  auto plan = PlanBuilder()
                  .tableScan(testSchema())
                  .project({"sort_key"})
                  .planNode();
  CursorParameters params;
  params.planNode = plan;
  params.maxDrivers = 1;
  params.copyResult = false;
  auto cursor = TaskCursor::create(params);
  for (auto& split : splits_) {
    cursor->task()->addSplit(
        "0", exec::Split(std::shared_ptr(split)));
  }
  cursor->task()->noMoreSplits("0");
  bool found = false;
  while (cursor->moveNext()) {
    auto* batch = cursor->current().get();
    if (batch->size() > 0) {
      ASSERT_TRUE(batch->sortOrder().has_value())
          << "Projection keeping sort key should preserve metadata";
      EXPECT_EQ(batch->sortOrder()->scope, SortOrderMetadata::Scope::kGlobal);
      found = true;
    }
  }
  ASSERT_TRUE(found);
}

TEST_F(ParquetSortOrderTest, ProjectClearsSortOrder_KeyDropped) {
  loadScenario(globalSortedFile_, globalSortedData_);
  // Project only value — sort key is dropped, so metadata should be cleared.
  auto plan = PlanBuilder()
                  .tableScan(testSchema())
                  .project({"value"})
                  .planNode();
  CursorParameters params;
  params.planNode = plan;
  params.maxDrivers = 1;
  params.copyResult = false;
  auto cursor = TaskCursor::create(params);
  for (auto& split : splits_) {
    cursor->task()->addSplit(
        "0", exec::Split(std::shared_ptr(split)));
  }
  cursor->task()->noMoreSplits("0");
  while (cursor->moveNext()) {
    auto* batch = cursor->current().get();
    if (batch->size() > 0) {
      EXPECT_FALSE(batch->sortOrder().has_value())
          << "Projection dropping sort key should clear metadata";
    }
  }
}

// ===========================================================================
// Layer 4: End-to-End Query Correctness
// ===========================================================================

TEST_F(ParquetSortOrderTest, OrderByTableScan_GloballySorted) {
  loadScenario(globalSortedFile_, globalSortedData_);
  auto plan = PlanBuilder()
                  .tableScan(testSchema())
                  .orderBy({"sort_key ASC NULLS LAST"}, false)
                  .planNode();
  assertQuery(plan, splits_, "SELECT * FROM tmp ORDER BY sort_key ASC NULLS LAST");
}

TEST_F(ParquetSortOrderTest, OrderByTableScan_IndividuallySorted) {
  loadScenario(perRgSortedFile_, perRgSortedData_);
  auto plan = PlanBuilder()
                  .tableScan(testSchema())
                  .orderBy({"sort_key ASC NULLS LAST"}, false)
                  .planNode();
  assertQuery(plan, splits_, "SELECT * FROM tmp ORDER BY sort_key ASC NULLS LAST");
}

TEST_F(ParquetSortOrderTest, OrderByTableScan_OneSorted) {
  loadScenario(oneSortedFile_, oneSortedData_);
  auto plan = PlanBuilder()
                  .tableScan(testSchema())
                  .orderBy({"sort_key ASC NULLS LAST"}, false)
                  .planNode();
  assertQuery(plan, splits_, "SELECT * FROM tmp ORDER BY sort_key ASC NULLS LAST");
}

TEST_F(ParquetSortOrderTest, OrderByTableScan_NoneSorted) {
  loadScenario(unsortedFile_, unsortedData_);
  auto plan = PlanBuilder()
                  .tableScan(testSchema())
                  .orderBy({"sort_key ASC NULLS LAST"}, false)
                  .planNode();
  assertQuery(plan, splits_, "SELECT * FROM tmp ORDER BY sort_key ASC NULLS LAST");
}

TEST_F(ParquetSortOrderTest, OrderByFilterTableScan_GloballySorted) {
  loadScenario(globalSortedFile_, globalSortedData_);
  auto plan =
      PlanBuilder()
          .tableScan(testSchema(), {"sort_key > 50"})
          .orderBy({"sort_key ASC NULLS LAST"}, false)
          .planNode();
  assertQuery(
      plan,
      splits_,
      "SELECT * FROM tmp WHERE sort_key > 50 ORDER BY sort_key ASC NULLS LAST");
}

TEST_F(ParquetSortOrderTest, OrderByProjectTableScan_GloballySorted) {
  loadScenario(globalSortedFile_, globalSortedData_);
  auto plan = PlanBuilder()
                  .tableScan(testSchema())
                  .project({"sort_key", "value + 1 as value_plus"})
                  .orderBy({"sort_key ASC NULLS LAST"}, false)
                  .planNode();
  assertQuery(
      plan,
      splits_,
      "SELECT sort_key, value + 1 as value_plus FROM tmp ORDER BY sort_key ASC NULLS LAST");
}

// ===========================================================================
// Layer 5: OrderBy Runtime Sort Elimination
// ===========================================================================

// These tests will pass once OrderBy checks incoming RowVector sort metadata
// and switches to pass-through mode for globally sorted input.

TEST_F(ParquetSortOrderTest, SortElimination_GloballySorted_MatchingKey) {
  loadScenario(globalSortedFile_, globalSortedData_);
  auto plan = PlanBuilder()
                  .tableScan(testSchema())
                  .orderBy({"sort_key ASC NULLS LAST"}, false)
                  .planNode();
  // Results must be correct.
  assertQuery(plan, splits_, "SELECT * FROM tmp ORDER BY sort_key ASC NULLS LAST");
  // TODO: Assert OrderBy used pass-through mode (check operator stats).
}

TEST_F(ParquetSortOrderTest, SortElimination_GloballySorted_NonMatchingKey) {
  loadScenario(globalSortedFile_, globalSortedData_);
  auto plan = PlanBuilder()
                  .tableScan(testSchema())
                  .orderBy({"value ASC NULLS LAST"}, false)
                  .planNode();
  assertQuery(plan, splits_, "SELECT * FROM tmp ORDER BY value ASC NULLS LAST");
  // OrderBy must perform full sort (different column).
}

TEST_F(ParquetSortOrderTest, SortElimination_GloballySorted_DescOnAsc) {
  loadScenario(globalSortedFile_, globalSortedData_);
  auto plan = PlanBuilder()
                  .tableScan(testSchema())
                  .orderBy({"sort_key DESC NULLS LAST"}, false)
                  .planNode();
  assertQuery(
      plan, splits_, "SELECT * FROM tmp ORDER BY sort_key DESC NULLS LAST");
  // OrderBy must perform full sort (direction mismatch).
}

TEST_F(ParquetSortOrderTest, SortElimination_NoneSorted_FullSort) {
  loadScenario(unsortedFile_, unsortedData_);
  auto plan = PlanBuilder()
                  .tableScan(testSchema())
                  .orderBy({"sort_key ASC NULLS LAST"}, false)
                  .planNode();
  assertQuery(plan, splits_, "SELECT * FROM tmp ORDER BY sort_key ASC NULLS LAST");
  // OrderBy must perform full sort (no metadata).
}

TEST_F(ParquetSortOrderTest, SortElimination_WithFilter_GloballySorted) {
  loadScenario(globalSortedFile_, globalSortedData_);
  auto plan =
      PlanBuilder()
          .tableScan(testSchema(), {"sort_key > 50"})
          .orderBy({"sort_key ASC NULLS LAST"}, false)
          .planNode();
  assertQuery(
      plan,
      splits_,
      "SELECT * FROM tmp WHERE sort_key > 50 ORDER BY sort_key ASC NULLS LAST");
  // TODO: Assert OrderBy used pass-through (filter preserves sort metadata).
}

TEST_F(ParquetSortOrderTest, SortElimination_WithProject_GloballySorted) {
  loadScenario(globalSortedFile_, globalSortedData_);
  auto plan = PlanBuilder()
                  .tableScan(testSchema())
                  .project({"sort_key", "value + 1 as value_plus"})
                  .orderBy({"sort_key ASC NULLS LAST"}, false)
                  .planNode();
  assertQuery(
      plan,
      splits_,
      "SELECT sort_key, value + 1 as value_plus FROM tmp ORDER BY sort_key ASC NULLS LAST");
  // TODO: Assert OrderBy used pass-through (projection preserved sort key).
}

TEST_F(ParquetSortOrderTest, SortElimination_ProjectRemovesSortKey_FullSort) {
  loadScenario(globalSortedFile_, globalSortedData_);
  auto plan = PlanBuilder()
                  .tableScan(testSchema())
                  .project({"value"})
                  .orderBy({"value ASC NULLS LAST"}, false)
                  .planNode();
  assertQuery(
      plan, splits_, "SELECT value FROM tmp ORDER BY value ASC NULLS LAST");
  // OrderBy must sort — sort_key was dropped by projection.
}

TEST_F(ParquetSortOrderTest, SortElimination_NullsFirstMismatch) {
  loadScenario(globalSortedFile_, globalSortedData_);
  auto plan = PlanBuilder()
                  .tableScan(testSchema())
                  .orderBy({"sort_key ASC NULLS FIRST"}, false)
                  .planNode();
  assertQuery(
      plan, splits_, "SELECT * FROM tmp ORDER BY sort_key ASC NULLS FIRST");
  // OrderBy must sort — nulls ordering mismatch.
}

// ===========================================================================
// Layer 6: Merge Optimization for Per-Row-Group Sorted Files
// ===========================================================================

TEST_F(ParquetSortOrderTest, MergeOptimization_IndividuallySorted_MatchingKey) {
  loadScenario(perRgSortedFile_, perRgSortedData_);
  auto plan = PlanBuilder()
                  .tableScan(testSchema())
                  .orderBy({"sort_key ASC NULLS LAST"}, false)
                  .planNode();
  assertQuery(plan, splits_, "SELECT * FROM tmp ORDER BY sort_key ASC NULLS LAST");
  // TODO: Assert OrderBy was replaced with merge (kLocal scope → merge).
}

TEST_F(ParquetSortOrderTest, MergeOptimization_IndividuallySorted_NonMatchingKey) {
  loadScenario(perRgSortedFile_, perRgSortedData_);
  auto plan = PlanBuilder()
                  .tableScan(testSchema())
                  .orderBy({"value ASC NULLS LAST"}, false)
                  .planNode();
  assertQuery(plan, splits_, "SELECT * FROM tmp ORDER BY value ASC NULLS LAST");
  // No merge optimization — wrong sort key.
}

TEST_F(ParquetSortOrderTest, MergeOptimization_IndividuallySorted_DescOnAsc) {
  loadScenario(perRgSortedFile_, perRgSortedData_);
  auto plan = PlanBuilder()
                  .tableScan(testSchema())
                  .orderBy({"sort_key DESC NULLS LAST"}, false)
                  .planNode();
  assertQuery(
      plan, splits_, "SELECT * FROM tmp ORDER BY sort_key DESC NULLS LAST");
  // No merge optimization — direction mismatch.
}

TEST_F(ParquetSortOrderTest, MergeOptimization_GloballySorted_UsesElimination) {
  loadScenario(globalSortedFile_, globalSortedData_);
  auto plan = PlanBuilder()
                  .tableScan(testSchema())
                  .orderBy({"sort_key ASC NULLS LAST"}, false)
                  .planNode();
  assertQuery(plan, splits_, "SELECT * FROM tmp ORDER BY sort_key ASC NULLS LAST");
  // TODO: Assert full elimination used (kGlobal > kLocal merge).
}

TEST_F(ParquetSortOrderTest, MergeOptimization_NoneSorted_NoOptimization) {
  loadScenario(unsortedFile_, unsortedData_);
  auto plan = PlanBuilder()
                  .tableScan(testSchema())
                  .orderBy({"sort_key ASC NULLS LAST"}, false)
                  .planNode();
  assertQuery(plan, splits_, "SELECT * FROM tmp ORDER BY sort_key ASC NULLS LAST");
  // No optimization — no metadata.
}

TEST_F(ParquetSortOrderTest, MergeOptimization_WithFilter_IndividuallySorted) {
  loadScenario(perRgSortedFile_, perRgSortedData_);
  auto plan =
      PlanBuilder()
          .tableScan(testSchema(), {"sort_key > 50"})
          .orderBy({"sort_key ASC NULLS LAST"}, false)
          .planNode();
  assertQuery(
      plan,
      splits_,
      "SELECT * FROM tmp WHERE sort_key > 50 ORDER BY sort_key ASC NULLS LAST");
  // TODO: Assert merge optimization applied (filter preserves per-RG sort).
}

// ===========================================================================
// Layer 7: TopN → Limit Optimization
// ===========================================================================

TEST_F(ParquetSortOrderTest, TopN_GloballySorted_MatchingKey_BecomesLimit) {
  loadScenario(globalSortedFile_, globalSortedData_);
  auto plan = PlanBuilder()
                  .tableScan(testSchema())
                  .topN({"sort_key ASC NULLS LAST"}, 10, false)
                  .planNode();
  assertQuery(
      plan,
      splits_,
      "SELECT * FROM tmp ORDER BY sort_key ASC NULLS LAST LIMIT 10");
  // TODO: Assert TopN used limit mode (no heap).
}

TEST_F(ParquetSortOrderTest, TopN_GloballySorted_NonMatchingKey_FullTopN) {
  loadScenario(globalSortedFile_, globalSortedData_);
  auto plan = PlanBuilder()
                  .tableScan(testSchema())
                  .topN({"value ASC NULLS LAST"}, 10, false)
                  .planNode();
  assertQuery(
      plan,
      splits_,
      "SELECT * FROM tmp ORDER BY value ASC NULLS LAST LIMIT 10");
  // Full TopN (sort key doesn't match).
}

TEST_F(ParquetSortOrderTest, TopN_GloballySorted_DescOnAsc_FullTopN) {
  loadScenario(globalSortedFile_, globalSortedData_);
  auto plan = PlanBuilder()
                  .tableScan(testSchema())
                  .topN({"sort_key DESC NULLS LAST"}, 10, false)
                  .planNode();
  assertQuery(
      plan,
      splits_,
      "SELECT * FROM tmp ORDER BY sort_key DESC NULLS LAST LIMIT 10");
  // Full TopN (direction mismatch).
}

TEST_F(ParquetSortOrderTest, TopN_NoneSorted_FullTopN) {
  loadScenario(unsortedFile_, unsortedData_);
  auto plan = PlanBuilder()
                  .tableScan(testSchema())
                  .topN({"sort_key ASC NULLS LAST"}, 10, false)
                  .planNode();
  assertQuery(
      plan,
      splits_,
      "SELECT * FROM tmp ORDER BY sort_key ASC NULLS LAST LIMIT 10");
  // Full TopN (no metadata).
}

TEST_F(ParquetSortOrderTest, TopN_IndividuallySorted_FullTopN) {
  loadScenario(perRgSortedFile_, perRgSortedData_);
  auto plan = PlanBuilder()
                  .tableScan(testSchema())
                  .topN({"sort_key ASC NULLS LAST"}, 10, false)
                  .planNode();
  assertQuery(
      plan,
      splits_,
      "SELECT * FROM tmp ORDER BY sort_key ASC NULLS LAST LIMIT 10");
  // Full TopN (kLocal, not global).
}

// ===========================================================================
// Layer 8: Window Streaming Optimization
// ===========================================================================

TEST_F(ParquetSortOrderTest, Window_GloballySorted_MatchingKeys_StreamingMode) {
  loadScenario(globalSortedFile_, globalSortedData_);
  auto plan =
      PlanBuilder()
          .tableScan(testSchema())
          .window({"row_number() over (order by sort_key ASC NULLS LAST) as rn"})
          .planNode();
  assertQuery(
      plan,
      splits_,
      "SELECT *, row_number() over (order by sort_key ASC NULLS LAST) as rn FROM tmp");
  // TODO: Assert streaming mode used.
}

TEST_F(ParquetSortOrderTest, Window_GloballySorted_NonMatchingKeys_SortMode) {
  loadScenario(globalSortedFile_, globalSortedData_);
  auto plan =
      PlanBuilder()
          .tableScan(testSchema())
          .window({"row_number() over (order by value ASC NULLS LAST) as rn"})
          .planNode();
  assertQuery(
      plan,
      splits_,
      "SELECT *, row_number() over (order by value ASC NULLS LAST) as rn FROM tmp");
  // Sort mode used (wrong key).
}

TEST_F(ParquetSortOrderTest, Window_NoneSorted_SortMode) {
  loadScenario(unsortedFile_, unsortedData_);
  auto plan =
      PlanBuilder()
          .tableScan(testSchema())
          .window(
              {"row_number() over (order by sort_key ASC NULLS LAST) as rn"})
          .planNode();
  assertQuery(
      plan,
      splits_,
      "SELECT *, row_number() over (order by sort_key ASC NULLS LAST) as rn FROM tmp");
  // Sort mode used (no metadata).
}

// ===========================================================================
// Layer 9: MergeJoin Optimization
// ===========================================================================

TEST_F(ParquetSortOrderTest, MergeJoin_BothSidesSorted_NoPreSort) {
  // Create a second globally sorted file for the right side of the join.
  // Use distinct column names to avoid duplicate column error in join.
  auto rightFile = TempFilePath::create();
  std::vector<RowVectorPtr> rightData;
  for (int rg = 0; rg < kNumRowGroups; ++rg) {
    std::vector<int64_t> sortKeys(kRowsPerRowGroup);
    std::vector<int32_t> values(kRowsPerRowGroup);
    for (int i = 0; i < kRowsPerRowGroup; ++i) {
      sortKeys[i] = rg * kRowsPerRowGroup + i + 1;
      values[i] = (rg * kRowsPerRowGroup + i) * 100;
    }
    rightData.push_back(makeRowVector(
        {"right_key", "right_value"},
        {makeFlatVector<int64_t>(sortKeys),
         makeFlatVector<int32_t>(values)}));
  }
  auto rightSchema =
      ROW({"right_key", "right_value"}, {BIGINT(), INTEGER()});
  writeParquetFile(rightFile->getPath(), rightData);

  // Set up left side.
  auto leftSplit = makeSplit(globalSortedFile_->getPath());
  auto rightSplit = makeSplit(rightFile->getPath());

  auto planNodeIdGenerator = std::make_shared<core::PlanNodeIdGenerator>();
  core::PlanNodeId leftScanId;
  core::PlanNodeId rightScanId;

  auto plan =
      PlanBuilder(planNodeIdGenerator)
          .tableScan(testSchema())
          .capturePlanNodeId(leftScanId)
          .mergeJoin(
              {"sort_key"},
              {"right_key"},
              PlanBuilder(planNodeIdGenerator)
                  .tableScan(rightSchema)
                  .capturePlanNodeId(rightScanId)
                  .planNode(),
              "",
              {"sort_key", "value", "right_value"},
              core::JoinType::kInner)
          .planNode();

  // Register DuckDB tables for validation.
  createDuckDbTable("left_t", globalSortedData_);
  createDuckDbTable("right_t", rightData);

  auto builder = AssertQueryBuilder(plan, duckDbQueryRunner_);
  builder.split(leftScanId, leftSplit)
      .split(rightScanId, rightSplit)
      .assertResults(
          "SELECT l.sort_key, l.value, r.right_value "
          "FROM left_t l JOIN right_t r ON l.sort_key = r.right_key "
          "ORDER BY l.sort_key");
  // TODO: Assert no pre-sort operators in the plan.
}

// ===========================================================================
// Layer 10: Streaming Aggregation Optimization
// ===========================================================================

TEST_F(ParquetSortOrderTest, StreamingAgg_GloballySorted_MatchingGroupKeys) {
  loadScenario(globalSortedFile_, globalSortedData_);
  auto plan = PlanBuilder()
                  .tableScan(testSchema())
                  .singleAggregation({"sort_key"}, {"sum(value)"})
                  .planNode();
  assertQuery(
      plan,
      splits_,
      "SELECT sort_key, sum(value) FROM tmp GROUP BY sort_key");
  // TODO: Assert streaming aggregation used (not hash-based).
}

TEST_F(ParquetSortOrderTest, StreamingAgg_GloballySorted_NonMatchingGroupKeys) {
  loadScenario(globalSortedFile_, globalSortedData_);
  auto plan = PlanBuilder()
                  .tableScan(testSchema())
                  .singleAggregation({"value"}, {"count(1)"})
                  .planNode();
  assertQuery(
      plan, splits_, "SELECT value, count(1) FROM tmp GROUP BY value");
  // Hash aggregation used (grouping key != sort key).
}

TEST_F(ParquetSortOrderTest, StreamingAgg_NoneSorted_HashAgg) {
  loadScenario(unsortedFile_, unsortedData_);
  auto plan = PlanBuilder()
                  .tableScan(testSchema())
                  .singleAggregation({"sort_key"}, {"sum(value)"})
                  .planNode();
  assertQuery(
      plan,
      splits_,
      "SELECT sort_key, sum(value) FROM tmp GROUP BY sort_key");
  // Hash aggregation used (no metadata).
}

int main(int argc, char** argv) {
  testing::InitGoogleTest(&argc, argv);
  folly::Init init(&argc, &argv, false);
  return RUN_ALL_TESTS();
}
