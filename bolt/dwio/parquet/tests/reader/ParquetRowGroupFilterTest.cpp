/*
 * Copyright (c) ByteDance Ltd. and/or its affiliates
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

#include <atomic>

#include <folly/synchronization/Baton.h>
#include <folly/synchronization/Latch.h>
#include "bolt/common/base/Fs.h"
#include "bolt/common/base/tests/GTestUtils.h"
#include "bolt/common/testutil/TestValue.h"
#include "bolt/connectors/hive/HiveConfig.h"
#include "bolt/connectors/hive/HiveConnector.h"
#include "bolt/dwio/common/FileSink.h"
#include "bolt/dwio/common/tests/utils/DataSetBuilder.h"
#include "bolt/dwio/parquet/writer/Writer.h"
#include "folly/experimental/EventCount.h"

#include "bolt/dwio/common/tests/utils/DataFiles.h"
#include "bolt/dwio/paimon/deletionvectors/DeletionFileReader.h"
#include "bolt/exec/OutputBufferManager.h"
#include "bolt/exec/PlanNodeStats.h"
#include "bolt/exec/TableScan.h"
#include "bolt/exec/tests/utils/AssertQueryBuilder.h"
#include "bolt/exec/tests/utils/Cursor.h"
#include "bolt/exec/tests/utils/HiveConnectorTestBase.h"
#include "bolt/exec/tests/utils/PlanBuilder.h"
#include "bolt/expression/ExprToSubfieldFilter.h"
#include "bolt/functions/sparksql/registration/Register.h"
#include "bolt/type/Timestamp.h"
#include "bolt/type/Type.h"
#include "bolt/type/tests/SubfieldFiltersBuilder.h"
using namespace bytedance::bolt;
using namespace bytedance::bolt::connector::hive;
using namespace bytedance::bolt::core;
using namespace bytedance::bolt::exec;
using namespace bytedance::bolt::common::test;
using namespace bytedance::bolt::exec::test;
using namespace bytedance::bolt::test;
using namespace bytedance::bolt::parquet;
using namespace bytedance::bolt::dwio::common;

class ParquetRowGroupFilterTest : public virtual HiveConnectorTestBase {
 protected:
  void SetUp() override {
    HiveConnectorTestBase::SetUp();
  }

  static void SetUpTestCase() {
    HiveConnectorTestBase::SetUpTestCase();
  }

 protected:
  template <typename K, typename V>
  void testSubfieldPruning(
      int32_t numBatches,
      int32_t vectorSize,
      const std::string& remainingFilter,
      std::vector<common::Subfield>&& bSubfields,
      int32_t expectedSize,
      const std::function<vector_size_t(vector_size_t)>& sizeAt,
      const std::function<K(vector_size_t, int32_t)>& keyAt,
      const std::function<V(vector_size_t, int32_t)>& valueAt,
      const bool nulls = false);
};

template <typename K, typename V>
void ParquetRowGroupFilterTest::testSubfieldPruning(
    int32_t numBatches,
    int32_t vectorSize,
    const std::string& remainingFilter,
    std::vector<common::Subfield>&& bSubfields,
    int32_t expectedSize,
    const std::function<vector_size_t(vector_size_t)>& sizeAt,
    const std::function<K(vector_size_t, int32_t)>& keyAt,
    const std::function<V(vector_size_t, int32_t)>& valueAt,
    const bool nulls) {
  std::vector<RowVectorPtr> batch;
  for (int j = 0; j < numBatches; ++j) {
    auto mapVector = this->makeMapVector<K, V>(
        vectorSize,
        [&](vector_size_t i) { return sizeAt(i); },
        [&](auto i) { return keyAt(i, j); },
        [&](auto i) { return valueAt(i, j); });
    if (nulls) {
      for (auto i = 0; i < vectorSize; i++) {
        if (i % 2 == 0) {
          mapVector->setNull(i, true);
        }
      }
    }

    auto vector = this->makeRowVector(
        {"a", "b"},
        {this->makeFlatVector<int64_t>(vectorSize, folly::identity),
         mapVector});
    batch.push_back(vector);
  }
  auto mapType = batch[0]->childAt(1)->type();
  auto rowType = asRowType(batch[0]->type());
  auto filePath = TempFilePath::create();

  auto path = filePath->path;
  auto localWriteFile = std::make_unique<LocalWriteFile>(path, true, false);
  auto sink = std::make_unique<WriteFileSink>(std::move(localWriteFile), path);

  bytedance::bolt::parquet::WriterOptions options;
  options.memoryPool = this->rootPool_.get();

  std::unique_ptr<bytedance::bolt::parquet::Writer> writer_ =
      std::make_unique<bytedance::bolt::parquet::Writer>(
          std::move(sink), options, rowType);

  for (auto& vector : batch) {
    writer_->write(vector);
    writer_->flush();
  }
  writer_->close();

  std::unordered_map<std::string, std::shared_ptr<connector::ColumnHandle>>
      assignments;
  assignments["a"] = std::make_shared<HiveColumnHandle>(
      "a", HiveColumnHandle::ColumnType::kRegular, BIGINT(), BIGINT());
  assignments["b"] = std::make_shared<HiveColumnHandle>(
      "b",
      HiveColumnHandle::ColumnType::kRegular,
      mapType,
      mapType,
      std::move(bSubfields));

  auto op = PlanBuilder()
                .startTableScan()
                .outputType(rowType)
                .remainingFilter(remainingFilter)
                .isFilterPushdownEnabled(true)
                .dataColumns(rowType)
                .assignments(assignments)
                .endTableScan()
                .planNode();
  auto split = makeHiveConnectorSplits(
      filePath->path, 1, dwio::common::FileFormat::PARQUET)[0];
  auto result = AssertQueryBuilder(op).split(split).copyResults(this->pool());

  auto rows = result->as<RowVector>();
  ASSERT_TRUE(rows);
  ASSERT_EQ(rows->size(), expectedSize);
}

TEST_F(ParquetRowGroupFilterTest, uniqueKeyMatch) {
  std::vector<common::Subfield> subfields;
  subfields.emplace_back("b[0]");
  this->testSubfieldPruning<int64_t, int64_t>(
      10,
      10,
      "b[0] < 10",
      std::move(subfields),
      1,
      [](auto i) { return i; },
      [](auto i, auto j) { return i + j; },
      [](auto i, auto j) { return i + 10 * j; });
}

TEST_F(ParquetRowGroupFilterTest, uniqueKeyMatchOtherValue) {
  std::vector<common::Subfield> subfields;
  subfields.emplace_back("b[0]");
  this->testSubfieldPruning<int64_t, int64_t>(
      10,
      10,
      "b[0] < 5",
      std::move(subfields),
      1,
      [](auto i) { return i; },
      [](auto i, auto j) { return i + j; },
      [](auto i, auto j) { return i + 10 * j; });
}

TEST_F(ParquetRowGroupFilterTest, uniqueKeyMatchLargerVec) {
  std::vector<common::Subfield> subfields;
  subfields.emplace_back("b[0]");
  this->testSubfieldPruning<int64_t, int64_t>(
      10,
      20,
      "b[0] < 15",
      std::move(subfields),
      1,
      [](auto i) { return i; },
      [](auto i, auto j) { return i + j; },
      [](auto i, auto j) { return i + 10 * j; });
}

TEST_F(ParquetRowGroupFilterTest, uniqueKeyNoMatch) {
  std::vector<common::Subfield> subfields;
  subfields.emplace_back("b[0]");
  this->testSubfieldPruning<int64_t, int64_t>(
      10,
      10,
      "b[0] > 15",
      std::move(subfields),
      0,
      [](auto i) { return i; },
      [](auto i, auto j) { return i + j; },
      [](auto i, auto j) { return i + 10 * j; });
}

TEST_F(ParquetRowGroupFilterTest, nonUniqueKeyNoMatch) {
  std::vector<common::Subfield> subfields;
  subfields.emplace_back("b[1]");
  this->testSubfieldPruning<int64_t, int64_t>(
      10,
      10,
      "b[1] > 15",
      std::move(subfields),
      0,
      [](auto i) { return i; },
      [](auto i, auto j) { return i + j; },
      [](auto i, auto j) { return i + 10 * j; });
}

TEST_F(ParquetRowGroupFilterTest, ConstantSizeAt) {
  std::vector<common::Subfield> subfields;
  subfields.emplace_back("b[1]");
  this->testSubfieldPruning<int64_t, int64_t>(
      10,
      10,
      "b[1] > 50",
      std::move(subfields),
      5,
      [](auto /*i*/) { return 5; },
      [](auto i, auto /*j*/) { return i; },
      [](auto i, auto j) { return i + 10 * j; });
}

TEST_F(ParquetRowGroupFilterTest, ConstantKey) {
  std::vector<common::Subfield> subfields;
  subfields.emplace_back("b[5]");
  this->testSubfieldPruning<int64_t, int64_t>(
      5,
      10,
      "b[5] > 30",
      std::move(subfields),
      40,
      [](auto /*i*/) { return 10; },
      [](auto i, auto /*j*/) { return 5; },
      [](auto i, auto j) { return i + 10 * j; });
}

TEST_F(ParquetRowGroupFilterTest, SequentialKeys) {
  std::vector<common::Subfield> subfields;
  subfields.emplace_back("b[4]");
  this->testSubfieldPruning<int64_t, int64_t>(
      10,
      10,
      "b[4] > 40",
      std::move(subfields),
      6,
      [](auto /*i*/) { return 10; },
      [](auto i, auto /*j*/) { return i; },
      [](auto i, auto j) { return i + 10 * j; });
}

TEST_F(ParquetRowGroupFilterTest, ValueDependsOnBatch) {
  std::vector<common::Subfield> subfields;
  subfields.emplace_back("b[1]");
  this->testSubfieldPruning<int64_t, int64_t>(
      10,
      10,
      "b[1] > 50",
      std::move(subfields),
      5,
      [](auto /*i*/) { return 10; },
      [](auto i, auto /*j*/) { return i; },
      [](auto i, auto j) { return i + 10 * j; });
}

TEST_F(ParquetRowGroupFilterTest, NoMatchingRows) {
  std::vector<common::Subfield> subfields;
  subfields.emplace_back("b[1]");
  this->testSubfieldPruning<int64_t, int64_t>(
      10,
      10,
      "b[1] > 1000",
      std::move(subfields),
      0,
      [](auto /*i*/) { return 10; },
      [](auto i, auto /*j*/) { return i; },
      [](auto i, auto j) { return i + 10 * j; });
}

TEST_F(ParquetRowGroupFilterTest, FirstRowOfEachBatchMatches) {
  std::vector<common::Subfield> subfields;
  subfields.emplace_back("b[1]");
  this->testSubfieldPruning<int64_t, int64_t>(
      5,
      5,
      "b[1] >= 0",
      std::move(subfields),
      5,
      [](auto /*i*/) { return 2; },
      [](auto i, auto /*j*/) { return i; },
      [](auto i, auto j) { return i + 10 * j; });
}

TEST_F(ParquetRowGroupFilterTest, LargeVectorSize) {
  std::vector<common::Subfield> subfields;
  subfields.emplace_back("b[50]");
  this->testSubfieldPruning<int64_t, int64_t>(
      2,
      100,
      "b[50] > 10",
      std::move(subfields),
      2,
      [](auto /*i*/) { return 100; },
      [](auto i, auto /*j*/) { return i; },
      [](auto i, auto j) { return i + j; });
}

TEST_F(ParquetRowGroupFilterTest, LargeNumBatches) {
  std::vector<common::Subfield> subfields;
  subfields.emplace_back("b[1]");
  this->testSubfieldPruning<int64_t, int64_t>(
      100,
      5,
      "b[1] > 500",
      std::move(subfields),
      50,
      [](auto /*i*/) { return 2; },
      [](auto i, auto /*j*/) { return i; },
      [](auto i, auto j) { return i + 10 * j; });
}

TEST_F(ParquetRowGroupFilterTest, ZeroSizeMap) {
  std::vector<common::Subfield> subfields;
  subfields.emplace_back("b[0]");
  this->testSubfieldPruning<int64_t, int64_t>(
      10,
      10,
      "b[0] > 0",
      std::move(subfields),
      0,
      [](auto /*i*/) { return 0; },
      [](auto i, auto /*j*/) { return i; },
      [](auto i, auto j) { return i + 10 * j; });
}

TEST_F(ParquetRowGroupFilterTest, NonZeroKey) {
  std::vector<common::Subfield> subfields;
  subfields.emplace_back("b[10]");
  this->testSubfieldPruning<int64_t, int64_t>(
      10,
      10,
      "b[10] > 50",
      std::move(subfields),
      4,
      [](auto /*i*/) { return 20; },
      [](auto i, auto /*j*/) { return i + 10; },
      [](auto i, auto j) { return i + 10 * j; });
}

TEST_F(ParquetRowGroupFilterTest, FilterOnSecondKey) {
  std::vector<common::Subfield> subfields;
  subfields.emplace_back("b[1]");
  this->testSubfieldPruning<int64_t, int64_t>(
      10,
      10,
      "b[1] < 10",
      std::move(subfields),
      1,
      [](auto i) { return i; },
      [](auto i, auto j) { return i + j; },
      [](auto i, auto j) { return i + 10 * j; });
}

TEST_F(ParquetRowGroupFilterTest, StringKeyMatch) {
  std::vector<common::Subfield> subfields;
  subfields.emplace_back("b");
  std::vector<std::string> keys;
  this->testSubfieldPruning<StringView, int64_t>(
      10,
      10,
      "element_at(b,'key1') < 10",
      std::move(subfields),
      1,
      [](auto i) { return i; },
      [&keys](auto i, auto j) {
        keys.emplace_back(fmt::format("key{}", i + j));
        return StringView(keys.back());
      },
      [](auto i, auto j) { return i + 10 * j; });
}

TEST_F(ParquetRowGroupFilterTest, NoMatchStringKey) {
  std::vector<common::Subfield> subfields;
  subfields.emplace_back("b[\"key100\"]");
  std::vector<std::string> keys;
  this->testSubfieldPruning<StringView, int64_t>(
      10,
      10,
      "element_at(b, 'key100') > 15",
      std::move(subfields),
      0,
      [](auto i) { return i; },
      [&keys](auto i, auto j) {
        keys.emplace_back(fmt::format("key{}", i + j));
        return StringView(keys.back());
      },
      [](auto i, auto j) { return i + 10 * j; });
}

TEST_F(ParquetRowGroupFilterTest, FilterOnMapValue) {
  std::vector<common::Subfield> subfields;
  subfields.emplace_back("b");
  this->testSubfieldPruning<int64_t, int64_t>(
      10,
      10,
      "element_at(b, 1) > 50",
      std::move(subfields),
      5,
      [](auto /*i*/) { return 10; },
      [](auto i, auto /*j*/) { return i; },
      [](auto i, auto j) { return i + 10 * j; });
}

TEST_F(ParquetRowGroupFilterTest, NullMap) {
  std::vector<common::Subfield> subfields;
  subfields.emplace_back("b[0]");
  this->testSubfieldPruning<int64_t, int64_t>(
      10,
      10,
      "b[0] < 10",
      std::move(subfields),
      1,
      [](auto i) { return i % 2 == 0 ? 0 : i; },
      [](auto i, auto j) { return i + j; },
      [](auto i, auto j) { return i + 10 * j; },
      true);
}

TEST_F(ParquetRowGroupFilterTest, ComplexFilter) {
  std::vector<common::Subfield> subfields;
  subfields.emplace_back("b[0]");
  subfields.emplace_back("b[1]");
  this->testSubfieldPruning<int64_t, int64_t>(
      10,
      10,
      "b[0] > 5 AND b[1] < 10",
      std::move(subfields),
      1,
      [](auto /*i*/) { return 2; },
      [](auto i, auto /*j*/) { return i % 2; },
      [](auto i, auto j) {
        auto r = i / 2;
        bool is_the_one = (r == 3 && j == 5);
        if (i % 2 == 0) { // key 0
          return is_the_one ? 6 : 0;
        } else { // key 1
          return is_the_one ? 9 : 20;
        }
      });
}

// ============================================================================
// LIKE / starts_with row group pruning integration tests.
//
// Write 3 row groups with distinct string value ranges, then query with
// LIKE prefix patterns and starts_with to verify row group pruning.
// ============================================================================

/// Helper to write a Parquet file with per-row-group string data.
/// Each RowVectorPtr becomes its own row group.
static void writeParquetRowGroups(
    const std::string& path,
    const std::vector<RowVectorPtr>& rowGroups,
    memory::MemoryPool* pool) {
  auto writeFile = std::make_unique<LocalWriteFile>(path, true, false);
  auto sink = std::make_unique<WriteFileSink>(std::move(writeFile), path);

  bytedance::bolt::parquet::WriterOptions options;
  options.memoryPool = pool;
  // Flush each row vector into its own row group.
  options.flushPolicyFactory = [&]() {
    return std::make_unique<bytedance::bolt::parquet::DefaultFlushPolicy>(
        1, 128 * 1024 * 1024);
  };

  auto writer = std::make_unique<bytedance::bolt::parquet::Writer>(
      std::move(sink), options, asRowType(rowGroups[0]->type()));

  for (const auto& rg : rowGroups) {
    writer->write(rg);
    writer->flush();
  }
  writer->close();
}

// Helper to make a flat string vector from a prefix + index format.
// Stores strings in 'storage' to ensure StringView lifetime.
static FlatVectorPtr<StringView> makeStringVector(
    int count,
    const std::string& prefix,
    memory::MemoryPool* pool,
    std::vector<std::string>& storage) {
  auto vector = BaseVector::create<FlatVector<StringView>>(
      VARCHAR(), count, pool);
  for (int i = 0; i < count; ++i) {
    storage.push_back(fmt::format("{}{}", prefix, i));
    vector->set(i, StringView(storage.back()));
  }
  return vector;
}

// Test: LIKE 'bbb%' prunes row groups with strings outside [bbb, bbc).
TEST_F(ParquetRowGroupFilterTest, LikePrefixPrunesRowGroups) {
  auto rowType = ROW({"s"}, {VARCHAR()});
  constexpr int kRowsPerGroup = 10;
  std::vector<std::string> storage;

  // Row group 0: strings "aaa0".."aaa9" (max < "bbb", should be pruned)
  auto rg0 = makeRowVector(
      {"s"}, {makeStringVector(kRowsPerGroup, "aaa", pool(), storage)});

  // Row group 1: strings "bbb0".."bbb9" (overlap with [bbb, bbc), kept)
  auto rg1 = makeRowVector(
      {"s"}, {makeStringVector(kRowsPerGroup, "bbb", pool(), storage)});

  // Row group 2: strings "ccc0".."ccc9" (min >= "bbc", should be pruned)
  auto rg2 = makeRowVector(
      {"s"}, {makeStringVector(kRowsPerGroup, "ccc", pool(), storage)});

  auto filePath = TempFilePath::create();
  writeParquetRowGroups(
      filePath->path, {rg0, rg1, rg2}, rootPool_.get());

  auto plan = PlanBuilder()
                  .startTableScan()
                  .outputType(rowType)
                  .remainingFilter("s like 'bbb%'")
                  .isFilterPushdownEnabled(true)
                  .dataColumns(rowType)
                  .endTableScan()
                  .planNode();
  auto split = makeHiveConnectorSplits(
      filePath->path, 1, dwio::common::FileFormat::PARQUET)[0];
  auto result =
      AssertQueryBuilder(plan).split(split).copyResults(pool());

  // Only row group 1 should survive pruning → 10 rows matching "bbb*"
  ASSERT_EQ(result->size(), kRowsPerGroup);
}

// Test: starts_with(s, 'bbb') produces the same pruning as LIKE 'bbb%'.
TEST_F(ParquetRowGroupFilterTest, StartsWithPrunesRowGroups) {
  auto rowType = ROW({"s"}, {VARCHAR()});
  constexpr int kRowsPerGroup = 10;
  std::vector<std::string> storage;

  auto rg0 = makeRowVector(
      {"s"}, {makeStringVector(kRowsPerGroup, "aaa", pool(), storage)});
  auto rg1 = makeRowVector(
      {"s"}, {makeStringVector(kRowsPerGroup, "bbb", pool(), storage)});
  auto rg2 = makeRowVector(
      {"s"}, {makeStringVector(kRowsPerGroup, "ccc", pool(), storage)});

  auto filePath = TempFilePath::create();
  writeParquetRowGroups(
      filePath->path, {rg0, rg1, rg2}, rootPool_.get());

  auto plan = PlanBuilder()
                  .startTableScan()
                  .outputType(rowType)
                  .remainingFilter("startswith(s, 'bbb')")
                  .isFilterPushdownEnabled(true)
                  .dataColumns(rowType)
                  .endTableScan()
                  .planNode();
  auto split = makeHiveConnectorSplits(
      filePath->path, 1, dwio::common::FileFormat::PARQUET)[0];
  auto result =
      AssertQueryBuilder(plan).split(split).copyResults(pool());

  ASSERT_EQ(result->size(), kRowsPerGroup);
}

// Test: Non-prefix LIKE '%bbb%' cannot prune row groups — all rows returned.
TEST_F(ParquetRowGroupFilterTest, LikeNonPrefixNoPruning) {
  auto rowType = ROW({"s"}, {VARCHAR()});
  constexpr int kRowsPerGroup = 10;
  std::vector<std::string> storage;

  auto rg0 = makeRowVector(
      {"s"}, {makeStringVector(kRowsPerGroup, "aaa", pool(), storage)});
  auto rg1 = makeRowVector(
      {"s"}, {makeStringVector(kRowsPerGroup, "xbbbx", pool(), storage)});

  auto filePath = TempFilePath::create();
  writeParquetRowGroups(
      filePath->path, {rg0, rg1}, rootPool_.get());

  auto plan = PlanBuilder()
                  .startTableScan()
                  .outputType(rowType)
                  .remainingFilter("s like '%bbb%'")
                  .isFilterPushdownEnabled(true)
                  .dataColumns(rowType)
                  .endTableScan()
                  .planNode();
  auto split = makeHiveConnectorSplits(
      filePath->path, 1, dwio::common::FileFormat::PARQUET)[0];
  auto result =
      AssertQueryBuilder(plan).split(split).copyResults(pool());

  // Non-prefix LIKE cannot prune, but row-level evaluation still applies.
  // rg0 values are "aaa0".."aaa9" → no "bbb" substring → 0 rows.
  // rg1 values are "xbbbx0".."xbbbx9" → all contain "bbb" → 10 rows.
  ASSERT_EQ(result->size(), kRowsPerGroup);
}

// Test: LIKE 'bbb%' with correct results (not just count).
TEST_F(ParquetRowGroupFilterTest, LikePrefixCorrectResults) {
  auto rowType = ROW({"s", "v"}, {VARCHAR(), INTEGER()});
  constexpr int kRowsPerGroup = 5;
  std::vector<std::string> storage;

  // Row group 0: s="aaa0".."aaa4", v=0..4
  auto rg0 = makeRowVector(
      {"s", "v"},
      {makeStringVector(kRowsPerGroup, "aaa", pool(), storage),
       makeFlatVector<int32_t>(
           kRowsPerGroup,
           [](auto i) { return static_cast<int32_t>(i); })});

  // Row group 1: s="bbb0".."bbb4", v=10..14
  auto rg1 = makeRowVector(
      {"s", "v"},
      {makeStringVector(kRowsPerGroup, "bbb", pool(), storage),
       makeFlatVector<int32_t>(
           kRowsPerGroup,
           [](auto i) { return static_cast<int32_t>(i + 10); })});

  // Row group 2: s="ccc0".."ccc4", v=20..24
  auto rg2 = makeRowVector(
      {"s", "v"},
      {makeStringVector(kRowsPerGroup, "ccc", pool(), storage),
       makeFlatVector<int32_t>(
           kRowsPerGroup,
           [](auto i) { return static_cast<int32_t>(i + 20); })});

  auto filePath = TempFilePath::create();
  writeParquetRowGroups(
      filePath->path, {rg0, rg1, rg2}, rootPool_.get());

  auto plan = PlanBuilder()
                  .startTableScan()
                  .outputType(rowType)
                  .remainingFilter("s like 'bbb%'")
                  .isFilterPushdownEnabled(true)
                  .dataColumns(rowType)
                  .endTableScan()
                  .planNode();
  auto split = makeHiveConnectorSplits(
      filePath->path, 1, dwio::common::FileFormat::PARQUET)[0];
  auto result =
      AssertQueryBuilder(plan).split(split).copyResults(pool());

  ASSERT_EQ(result->size(), kRowsPerGroup);

  // Verify the result values come from row group 1: v = 10..14
  auto* values = result->childAt(1)->asFlatVector<int32_t>();
  std::vector<int32_t> actual;
  for (int i = 0; i < result->size(); ++i) {
    actual.push_back(values->valueAt(i));
  }
  std::sort(actual.begin(), actual.end());
  EXPECT_EQ(actual, (std::vector<int32_t>{10, 11, 12, 13, 14}));
}
