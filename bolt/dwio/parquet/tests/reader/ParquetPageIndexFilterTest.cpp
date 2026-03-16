/*
 * Copyright (c) ByteDance Ltd. and/or its affiliates.
 * SPDX-License-Identifier: Apache-2.0
 */

#include <folly/init/Init.h>

#include "bolt/common/base/tests/GTestUtils.h"
#include "bolt/connectors/hive/HiveConfig.h"
#include "bolt/connectors/hive/HiveConnector.h"
#include "bolt/dwio/common/FileSink.h"
#include "bolt/dwio/common/tests/utils/DataFiles.h"
#include "bolt/dwio/parquet/reader/Statistics.h"
#include "bolt/dwio/parquet/writer/Writer.h"
#include "bolt/exec/PlanNodeStats.h"
#include "bolt/exec/tests/utils/AssertQueryBuilder.h"
#include "bolt/exec/tests/utils/Cursor.h"
#include "bolt/exec/tests/utils/HiveConnectorTestBase.h"
#include "bolt/exec/tests/utils/PlanBuilder.h"
#include "bolt/expression/ExprToSubfieldFilter.h"
#include "bolt/type/Type.h"

using namespace bytedance::bolt;
using namespace bytedance::bolt::connector::hive;
using namespace bytedance::bolt::core;
using namespace bytedance::bolt::exec;
using namespace bytedance::bolt::exec::test;
using namespace bytedance::bolt::parquet;
using namespace bytedance::bolt::dwio::common;

// ============================================================================
// Unit tests: buildColumnStatisticsFromPageIndex
// ============================================================================

class PageIndexStatisticsTest : public testing::Test {};

TEST_F(PageIndexStatisticsTest, BuildPageStatsInteger) {
  // Encode int32 min=10, max=50 in PLAIN encoding (little-endian).
  int32_t minVal = 10, maxVal = 50;
  std::string encodedMin(
      reinterpret_cast<const char*>(&minVal), sizeof(minVal));
  std::string encodedMax(
      reinterpret_cast<const char*>(&maxVal), sizeof(maxVal));

  auto type = INTEGER();
  auto stats = parquet::buildColumnStatisticsFromPageIndex(
      encodedMin, encodedMax, /*isNullPage=*/false,
      /*nullCount=*/5, /*numRowsInPage=*/100, *type);
  ASSERT_NE(stats, nullptr);

  auto* intStats =
      dynamic_cast<const dwio::common::IntegerColumnStatistics*>(stats.get());
  ASSERT_NE(intStats, nullptr);
  ASSERT_TRUE(intStats->getMinimum().has_value());
  ASSERT_TRUE(intStats->getMaximum().has_value());
  EXPECT_EQ(intStats->getMinimum().value(), 10);
  EXPECT_EQ(intStats->getMaximum().value(), 50);
  ASSERT_TRUE(intStats->getNumberOfValues().has_value());
  EXPECT_EQ(intStats->getNumberOfValues().value(), 95); // 100 - 5 nulls
}

TEST_F(PageIndexStatisticsTest, BuildPageStatsBigint) {
  int64_t minVal = -1000, maxVal = 999;
  std::string encodedMin(
      reinterpret_cast<const char*>(&minVal), sizeof(minVal));
  std::string encodedMax(
      reinterpret_cast<const char*>(&maxVal), sizeof(maxVal));

  auto type = BIGINT();
  auto stats = parquet::buildColumnStatisticsFromPageIndex(
      encodedMin, encodedMax, /*isNullPage=*/false,
      /*nullCount=*/0, /*numRowsInPage=*/200, *type);
  ASSERT_NE(stats, nullptr);

  auto* intStats =
      dynamic_cast<const dwio::common::IntegerColumnStatistics*>(stats.get());
  ASSERT_NE(intStats, nullptr);
  EXPECT_EQ(intStats->getMinimum().value(), -1000);
  EXPECT_EQ(intStats->getMaximum().value(), 999);
  EXPECT_EQ(intStats->getNumberOfValues().value(), 200);
}

TEST_F(PageIndexStatisticsTest, BuildPageStatsDouble) {
  double minVal = 1.5, maxVal = 99.9;
  std::string encodedMin(
      reinterpret_cast<const char*>(&minVal), sizeof(minVal));
  std::string encodedMax(
      reinterpret_cast<const char*>(&maxVal), sizeof(maxVal));

  auto type = DOUBLE();
  auto stats = parquet::buildColumnStatisticsFromPageIndex(
      encodedMin, encodedMax, /*isNullPage=*/false,
      /*nullCount=*/0, /*numRowsInPage=*/50, *type);
  ASSERT_NE(stats, nullptr);

  auto* dblStats =
      dynamic_cast<const dwio::common::DoubleColumnStatistics*>(stats.get());
  ASSERT_NE(dblStats, nullptr);
  EXPECT_DOUBLE_EQ(dblStats->getMinimum().value(), 1.5);
  EXPECT_DOUBLE_EQ(dblStats->getMaximum().value(), 99.9);
}

TEST_F(PageIndexStatisticsTest, BuildPageStatsString) {
  std::string minVal = "apple";
  std::string maxVal = "zebra";

  auto type = VARCHAR();
  auto stats = parquet::buildColumnStatisticsFromPageIndex(
      minVal, maxVal, /*isNullPage=*/false,
      /*nullCount=*/2, /*numRowsInPage=*/10, *type);
  ASSERT_NE(stats, nullptr);

  auto* strStats =
      dynamic_cast<const dwio::common::StringColumnStatistics*>(stats.get());
  ASSERT_NE(strStats, nullptr);
  EXPECT_EQ(strStats->getMinimum().value(), "apple");
  EXPECT_EQ(strStats->getMaximum().value(), "zebra");
  EXPECT_EQ(strStats->getNumberOfValues().value(), 8);
}

TEST_F(PageIndexStatisticsTest, BuildPageStatsNullPage) {
  auto type = INTEGER();
  auto stats = parquet::buildColumnStatisticsFromPageIndex(
      "", "", /*isNullPage=*/true,
      /*nullCount=*/100, /*numRowsInPage=*/100, *type);
  ASSERT_NE(stats, nullptr);
  ASSERT_TRUE(stats->getNumberOfValues().has_value());
  EXPECT_EQ(stats->getNumberOfValues().value(), 0);
  ASSERT_TRUE(stats->hasNull().has_value());
  EXPECT_TRUE(stats->hasNull().value());
}

TEST_F(PageIndexStatisticsTest, BuildPageStatsFloat) {
  float minVal = -3.14f, maxVal = 2.71f;
  std::string encodedMin(
      reinterpret_cast<const char*>(&minVal), sizeof(minVal));
  std::string encodedMax(
      reinterpret_cast<const char*>(&maxVal), sizeof(maxVal));

  auto type = REAL();
  auto stats = parquet::buildColumnStatisticsFromPageIndex(
      encodedMin, encodedMax, /*isNullPage=*/false,
      /*nullCount=*/0, /*numRowsInPage=*/20, *type);
  ASSERT_NE(stats, nullptr);

  auto* dblStats =
      dynamic_cast<const dwio::common::DoubleColumnStatistics*>(stats.get());
  ASSERT_NE(dblStats, nullptr);
  EXPECT_TRUE(dblStats->getMinimum().has_value());
  EXPECT_TRUE(dblStats->getMaximum().has_value());
}

// ============================================================================
// Integration tests: end-to-end page index filtering via table scan
// ============================================================================

class ParquetPageIndexFilterTest : public HiveConnectorTestBase {
 protected:
  void SetUp() override {
    HiveConnectorTestBase::SetUp();
  }

  static void SetUpTestCase() {
    HiveConnectorTestBase::SetUpTestCase();
  }

  /// Write a parquet file with small page size and page index enabled.
  /// Each RowVectorPtr in 'rowGroups' becomes a separate row group.
  void writeParquetFileWithPageIndex(
      const std::string& path,
      const std::vector<RowVectorPtr>& rowGroups,
      int64_t dataPageSize = 1024) {
    ASSERT_GT(rowGroups.size(), 0);
    auto writeFile = std::make_unique<LocalWriteFile>(path, true, false);
    auto sink = std::make_unique<WriteFileSink>(std::move(writeFile), path);

    parquet::WriterOptions options;
    auto childPool =
        rootPool_->addAggregateChild("PageIndexFilterTest.Writer");
    options.memoryPool = childPool.get();
    options.writePageIndex = true;
    options.dataPageSize = dataPageSize;
    options.enableDictionary = false; // Use PLAIN encoding for page-level stats
    // Flush each row vector into its own row group.
    options.flushPolicyFactory = [&]() {
      return std::make_unique<parquet::DefaultFlushPolicy>(
          1, 128 * 1024 * 1024);
    };

    auto writer = std::make_unique<parquet::Writer>(
        std::move(sink), options, asRowType(rowGroups[0]->type()));

    for (const auto& rg : rowGroups) {
      writer->write(rg);
      writer->flush();
    }
    writer->close();
  }

  /// Write a parquet file WITHOUT page index (no ColumnIndex/OffsetIndex).
  void writeParquetFileNoPageIndex(
      const std::string& path,
      const std::vector<RowVectorPtr>& rowGroups) {
    ASSERT_GT(rowGroups.size(), 0);
    auto writeFile = std::make_unique<LocalWriteFile>(path, true, false);
    auto sink = std::make_unique<WriteFileSink>(std::move(writeFile), path);

    parquet::WriterOptions options;
    auto childPool =
        rootPool_->addAggregateChild("PageIndexFilterTest.WriterNoIdx");
    options.memoryPool = childPool.get();
    options.writePageIndex = false;
    options.dataPageSize = 1024;
    options.enableDictionary = false;
    options.flushPolicyFactory = [&]() {
      return std::make_unique<parquet::DefaultFlushPolicy>(
          1, 128 * 1024 * 1024);
    };

    auto writer = std::make_unique<parquet::Writer>(
        std::move(sink), options, asRowType(rowGroups[0]->type()));

    for (const auto& rg : rowGroups) {
      writer->write(rg);
      writer->flush();
    }
    writer->close();
  }

  /// Run a table scan with optional filter and return results.
  RowVectorPtr scan(
      const std::string& filePath,
      const RowTypePtr& rowType,
      const std::string& remainingFilter = "") {
    auto plan = PlanBuilder()
                    .startTableScan()
                    .outputType(rowType)
                    .remainingFilter(remainingFilter)
                    .isFilterPushdownEnabled(true)
                    .dataColumns(rowType)
                    .endTableScan()
                    .planNode();
    auto split = makeHiveConnectorSplits(
        filePath, 1, dwio::common::FileFormat::PARQUET)[0];
    return AssertQueryBuilder(plan).split(split).copyResults(pool());
  }

  /// Helper to generate sorted integer data for a single row group.
  /// Values are [base, base+1, ..., base+numRows-1].
  RowVectorPtr makeSortedIntRowGroup(
      int64_t base,
      int32_t numRows,
      const RowTypePtr& rowType) {
    auto sortKey = makeFlatVector<int64_t>(
        numRows, [base](auto i) { return base + i; });
    auto value = makeFlatVector<int32_t>(
        numRows, [base](auto i) { return static_cast<int32_t>(base + i); });
    return makeRowVector(rowType->names(), {sortKey, value});
  }
};

// Test: sorted integer column, range filter skips pages.
// Write 1000 sorted integers in one row group with small page size.
// Filter for values in a narrow range that only spans 1-2 pages.
// Verify correct results are returned.
TEST_F(ParquetPageIndexFilterTest, IntegerRangeFilterSkipsPages) {
  auto rowType = ROW({"c0", "c1"}, {BIGINT(), INTEGER()});
  constexpr int kNumRows = 1000;

  // Write sorted data [0..999] in a single row group.
  auto data = makeSortedIntRowGroup(0, kNumRows, rowType);
  auto filePath = TempFilePath::create();
  writeParquetFileWithPageIndex(filePath->path, {data});

  // Filter c0 >= 500 AND c0 < 510: should match exactly 10 rows.
  auto result = scan(filePath->path, rowType, "c0 >= 500 AND c0 < 510");
  ASSERT_EQ(result->size(), 10);
  auto* values = result->childAt(0)->asFlatVector<int64_t>();
  for (int i = 0; i < 10; ++i) {
    EXPECT_EQ(values->valueAt(i), 500 + i);
  }
}

// Test: filter matches all rows — no pages should be skipped.
TEST_F(ParquetPageIndexFilterTest, FilterMatchesAllRows) {
  auto rowType = ROW({"c0", "c1"}, {BIGINT(), INTEGER()});
  constexpr int kNumRows = 500;

  auto data = makeSortedIntRowGroup(0, kNumRows, rowType);
  auto filePath = TempFilePath::create();
  writeParquetFileWithPageIndex(filePath->path, {data});

  // Filter c0 >= 0: matches everything.
  auto result = scan(filePath->path, rowType, "c0 >= 0");
  EXPECT_EQ(result->size(), kNumRows);
}

// Test: filter matches no rows — all pages should be skipped.
TEST_F(ParquetPageIndexFilterTest, FilterMatchesNoRows) {
  auto rowType = ROW({"c0", "c1"}, {BIGINT(), INTEGER()});
  constexpr int kNumRows = 500;

  auto data = makeSortedIntRowGroup(0, kNumRows, rowType);
  auto filePath = TempFilePath::create();
  writeParquetFileWithPageIndex(filePath->path, {data});

  // Filter c0 > 9999: matches nothing.
  auto result = scan(filePath->path, rowType, "c0 > 9999");
  EXPECT_EQ(result->size(), 0);
}

// Test: multiple row groups, only some pages in some RGs match.
TEST_F(ParquetPageIndexFilterTest, MultipleRowGroups) {
  auto rowType = ROW({"c0", "c1"}, {BIGINT(), INTEGER()});
  constexpr int kRowsPerRG = 500;

  // RG0: [0..499], RG1: [500..999], RG2: [1000..1499]
  std::vector<RowVectorPtr> data;
  for (int rg = 0; rg < 3; ++rg) {
    data.push_back(
        makeSortedIntRowGroup(rg * kRowsPerRG, kRowsPerRG, rowType));
  }

  auto filePath = TempFilePath::create();
  writeParquetFileWithPageIndex(filePath->path, data);

  // Filter c0 >= 400 AND c0 < 600: spans RG0 and RG1.
  auto result = scan(filePath->path, rowType, "c0 >= 400 AND c0 < 600");
  EXPECT_EQ(result->size(), 200);

  // Verify data correctness.
  auto* values = result->childAt(0)->asFlatVector<int64_t>();
  for (int i = 0; i < 200; ++i) {
    EXPECT_EQ(values->valueAt(i), 400 + i);
  }
}

// Test: string column with page index filtering.
TEST_F(ParquetPageIndexFilterTest, StringFilterSkipsPages) {
  auto rowType = ROW({"s0"}, {VARCHAR()});
  constexpr int kNumRows = 500;

  // Sorted string column: "aaa000" .. "aaa499"
  auto strCol = makeFlatVector<StringView>(kNumRows, [](auto i) {
    auto str = fmt::format("aaa{:03d}", i);
    return StringView(str);
  });
  auto data = makeRowVector(rowType->names(), {strCol});
  auto filePath = TempFilePath::create();
  writeParquetFileWithPageIndex(filePath->path, {data});

  // Filter for values >= 'aaa490': should match 10 rows.
  auto result = scan(filePath->path, rowType, "s0 >= 'aaa490'");
  EXPECT_EQ(result->size(), 10);
}

// Test: file without page index falls back gracefully.
TEST_F(ParquetPageIndexFilterTest, NoPageIndexGracefulFallback) {
  auto rowType = ROW({"c0", "c1"}, {BIGINT(), INTEGER()});
  constexpr int kNumRows = 500;

  auto data = makeSortedIntRowGroup(0, kNumRows, rowType);
  auto filePath = TempFilePath::create();
  writeParquetFileNoPageIndex(filePath->path, {data});

  // Should still return correct results even without page index.
  auto result = scan(filePath->path, rowType, "c0 >= 200 AND c0 < 300");
  EXPECT_EQ(result->size(), 100);
  auto* values = result->childAt(0)->asFlatVector<int64_t>();
  for (int i = 0; i < 100; ++i) {
    EXPECT_EQ(values->valueAt(i), 200 + i);
  }
}

// Test: config disabled → no page index filtering, but results still correct.
TEST_F(ParquetPageIndexFilterTest, DisabledByConfig) {
  auto rowType = ROW({"c0", "c1"}, {BIGINT(), INTEGER()});
  constexpr int kNumRows = 500;

  auto data = makeSortedIntRowGroup(0, kNumRows, rowType);
  auto filePath = TempFilePath::create();
  writeParquetFileWithPageIndex(filePath->path, {data});

  // Disable page index filter via config.
  resetHiveConnector(std::make_shared<config::ConfigBase>(
      std::unordered_map<std::string, std::string>{
          {HiveConfig::kParquetPageIndexFilterEnabled, "false"}}));

  auto result = scan(filePath->path, rowType, "c0 >= 200 AND c0 < 300");
  EXPECT_EQ(result->size(), 100);

  // Reset back to default config.
  resetHiveConnector(std::make_shared<config::ConfigBase>(
      std::unordered_map<std::string, std::string>()));
}

// Test: correctness — results with page index filter must match full scan
// filtered results.
TEST_F(ParquetPageIndexFilterTest, CorrectnessMatchesFullScan) {
  auto rowType = ROW({"c0", "c1"}, {BIGINT(), INTEGER()});
  constexpr int kNumRows = 1000;

  auto data = makeSortedIntRowGroup(0, kNumRows, rowType);
  auto filePath = TempFilePath::create();
  writeParquetFileWithPageIndex(filePath->path, {data});

  // Full scan with no filter.
  auto fullResult = scan(filePath->path, rowType);
  ASSERT_EQ(fullResult->size(), kNumRows);

  // Filtered scan.
  auto filteredResult =
      scan(filePath->path, rowType, "c0 >= 100 AND c0 < 200");
  ASSERT_EQ(filteredResult->size(), 100);

  // Verify filtered results are a subset of full results with correct values.
  auto* filteredVals = filteredResult->childAt(0)->asFlatVector<int64_t>();
  for (int i = 0; i < 100; ++i) {
    EXPECT_EQ(filteredVals->valueAt(i), 100 + i);
  }
}

// Test: boundary case — filter exactly matches one page's range.
TEST_F(ParquetPageIndexFilterTest, ExactPageBoundary) {
  auto rowType = ROW({"c0", "c1"}, {BIGINT(), INTEGER()});
  constexpr int kNumRows = 1000;

  auto data = makeSortedIntRowGroup(0, kNumRows, rowType);
  auto filePath = TempFilePath::create();
  writeParquetFileWithPageIndex(filePath->path, {data});

  // Filter at the very beginning.
  auto result = scan(filePath->path, rowType, "c0 < 10");
  EXPECT_EQ(result->size(), 10);

  // Filter at the very end.
  result = scan(filePath->path, rowType, "c0 >= 990");
  EXPECT_EQ(result->size(), 10);
}

// Test: unsorted data — pages can't be effectively filtered, but
// correctness must hold.
TEST_F(ParquetPageIndexFilterTest, UnsortedDataCorrectness) {
  auto rowType = ROW({"c0", "c1"}, {BIGINT(), INTEGER()});
  constexpr int kNumRows = 500;

  // Unsorted data: interleaved pattern.
  auto sortKey = makeFlatVector<int64_t>(
      kNumRows, [](auto i) { return (i * 37) % 500; });
  auto value = makeFlatVector<int32_t>(
      kNumRows, [](auto i) { return static_cast<int32_t>(i); });
  auto data = makeRowVector(rowType->names(), {sortKey, value});
  auto filePath = TempFilePath::create();
  writeParquetFileWithPageIndex(filePath->path, {data});

  // Full scan to get expected count for filter.
  auto fullResult = scan(filePath->path, rowType);
  int expectedCount = 0;
  auto* vals = fullResult->childAt(0)->asFlatVector<int64_t>();
  for (int i = 0; i < fullResult->size(); ++i) {
    if (vals->valueAt(i) >= 100 && vals->valueAt(i) < 200) {
      ++expectedCount;
    }
  }

  auto filteredResult =
      scan(filePath->path, rowType, "c0 >= 100 AND c0 < 200");
  EXPECT_EQ(filteredResult->size(), expectedCount);
}
