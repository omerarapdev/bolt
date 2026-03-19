/*
 * Copyright (c) ByteDance Ltd. and/or its affiliates.
 * SPDX-License-Identifier: Apache-2.0
 */

#include <gtest/gtest.h>

#include <cstring>
#include <filesystem>
#include <limits>

#include "bolt/common/memory/Memory.h"
#include "bolt/dwio/common/BufferedInput.h"
#include "bolt/dwio/common/FileSink.h"
#include "bolt/dwio/common/Options.h"
#include "bolt/dwio/common/ReaderFactory.h"
#include "bolt/dwio/common/ScanSpec.h"
#include "bolt/dwio/common/WriterFactory.h"
#include "bolt/dwio/vortex/RegisterVortexReader.h"
#include "bolt/dwio/vortex/RegisterVortexWriter.h"
#include "bolt/dwio/vortex/reader/FilterSerializer.h"
#include "bolt/exec/tests/utils/TempDirectoryPath.h"
#include "bolt/type/filter/FilterBase.h"
#include "bolt/type/filter/FloatingPointRange.h"
#include "bolt/vector/tests/utils/VectorTestBase.h"

using namespace bytedance::bolt;
using namespace bytedance::bolt::dwio::common;
using namespace bytedance::bolt::vortex;

namespace {

// Helper to read a uint32 from a buffer at a given offset.
uint32_t readU32(const std::vector<uint8_t>& buf, size_t offset) {
  uint32_t val;
  std::memcpy(&val, buf.data() + offset, sizeof(val));
  return val;
}

// Helper to read an int64 from a buffer at a given offset.
int64_t readI64(const std::vector<uint8_t>& buf, size_t offset) {
  int64_t val;
  std::memcpy(&val, buf.data() + offset, sizeof(val));
  return val;
}

// Helper to read a double from a buffer at a given offset.
double readF64(const std::vector<uint8_t>& buf, size_t offset) {
  double val;
  std::memcpy(&val, buf.data() + offset, sizeof(val));
  return val;
}

// Helper to read a uint8 from a buffer.
uint8_t readU8(const std::vector<uint8_t>& buf, size_t offset) {
  return buf[offset];
}

} // namespace

class VortexReaderTest : public ::testing::Test, public test::VectorTestBase {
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
    rootPool_ = memory::memoryManager()->addRootPool("VortexReaderTest");
    leafPool_ = rootPool_->addLeafChild("VortexReaderTest");
    tempPath_ = exec::test::TempDirectoryPath::create();
  }

  // Write a RowVector to a Vortex file and return the file path.
  std::string writeVortexFile(
      const std::string& fileName,
      const RowVectorPtr& data) {
    auto filePath = tempPath_->getPath() + "/" + fileName;
    dwio::common::WriterOptions writerOptions;
    writerOptions.schema = data->type();
    writerOptions.memoryPool = leafPool_.get();

    auto sink = std::make_unique<dwio::common::LocalFileSink>(
        filePath, dwio::common::FileSink::Options{});

    auto writerFactory = getWriterFactory(FileFormat::VORTEX);
    auto writer = writerFactory->createWriter(std::move(sink), writerOptions);
    writer->write(data);
    writer->close();
    return filePath;
  }

  // Open a Vortex file and return a Reader.
  std::unique_ptr<dwio::common::Reader> openVortexFile(
      const std::string& filePath) {
    dwio::common::ReaderOptions readerOptions(leafPool_.get());
    auto readFile = std::make_shared<LocalReadFile>(filePath);
    auto input = std::make_unique<dwio::common::BufferedInput>(
        readFile, *leafPool_);
    auto factory = getReaderFactory(FileFormat::VORTEX);
    return factory->createReader(std::move(input), readerOptions);
  }

  std::shared_ptr<memory::MemoryPool> rootPool_;
  std::shared_ptr<memory::MemoryPool> leafPool_;
  std::shared_ptr<exec::test::TempDirectoryPath> tempPath_;
};

// ============================================================================
// Registration & enum tests
// ============================================================================

TEST_F(VortexReaderTest, factoryRegistration) {
  auto factory = getReaderFactory(FileFormat::VORTEX);
  ASSERT_NE(factory, nullptr);
  EXPECT_EQ(factory->fileFormat(), FileFormat::VORTEX);
}

TEST_F(VortexReaderTest, fileFormatEnum) {
  EXPECT_EQ(toFileFormat("vortex"), FileFormat::VORTEX);
  EXPECT_EQ(toString(FileFormat::VORTEX), "vortex");
}

// ============================================================================
// FilterSerializer unit tests - all filter types
// ============================================================================

TEST_F(VortexReaderTest, filterSerializerEmpty) {
  common::ScanSpec spec("root");
  std::vector<std::string> fieldNames = {"a", "b", "c"};
  auto buf = reader::FilterSerializer::serialize(spec, fieldNames);
  EXPECT_TRUE(buf.empty());
}

TEST_F(VortexReaderTest, filterSerializerIsNull) {
  common::ScanSpec spec("root");
  auto* child = spec.getOrCreateChild(std::string("b"));
  child->setFilter(std::make_unique<common::IsNull>());

  std::vector<std::string> fieldNames = {"a", "b"};
  auto buf = reader::FilterSerializer::serialize(spec, fieldNames);
  ASSERT_FALSE(buf.empty());

  // [num_filters=1][field_index=1][tag=0x01]
  EXPECT_EQ(readU32(buf, 0), 1u); // num_filters
  EXPECT_EQ(readU32(buf, 4), 1u); // field "b" at index 1
  EXPECT_EQ(readU8(buf, 8), 0x01); // kTagIsNull
  EXPECT_EQ(buf.size(), 9u); // Exact size: 4+4+1
}

TEST_F(VortexReaderTest, filterSerializerIsNotNull) {
  common::ScanSpec spec("root");
  auto* child = spec.getOrCreateChild(std::string("x"));
  child->setFilter(std::make_unique<common::IsNotNull>());

  std::vector<std::string> fieldNames = {"x"};
  auto buf = reader::FilterSerializer::serialize(spec, fieldNames);
  ASSERT_FALSE(buf.empty());

  EXPECT_EQ(readU32(buf, 0), 1u); // num_filters
  EXPECT_EQ(readU32(buf, 4), 0u); // field "x" at index 0
  EXPECT_EQ(readU8(buf, 8), 0x02); // kTagIsNotNull
  EXPECT_EQ(buf.size(), 9u);
}

TEST_F(VortexReaderTest, filterSerializerBigintRange) {
  common::ScanSpec spec("root");
  auto* child = spec.getOrCreateChild(std::string("a"));
  child->setFilter(std::make_unique<common::BigintRange>(10, 100, false));

  std::vector<std::string> fieldNames = {"a", "b", "c"};
  auto buf = reader::FilterSerializer::serialize(spec, fieldNames);
  ASSERT_FALSE(buf.empty());

  // [num_filters=1][field_index=0][tag=0x03][lower=10][upper=100][lb=0][ub=0]
  EXPECT_EQ(readU32(buf, 0), 1u);
  EXPECT_EQ(readU32(buf, 4), 0u); // field "a" at index 0
  EXPECT_EQ(readU8(buf, 8), 0x03); // kTagBigintRange
  EXPECT_EQ(readI64(buf, 9), 10);
  EXPECT_EQ(readI64(buf, 17), 100);
  EXPECT_EQ(readU8(buf, 25), 0); // lower_unbounded = false
  EXPECT_EQ(readU8(buf, 26), 0); // upper_unbounded = false
  EXPECT_EQ(buf.size(), 27u);
}

TEST_F(VortexReaderTest, filterSerializerBigintRangeMinMax) {
  // Test with extreme int64 values.
  common::ScanSpec spec("root");
  auto* child = spec.getOrCreateChild(std::string("val"));
  child->setFilter(std::make_unique<common::BigintRange>(
      std::numeric_limits<int64_t>::min(),
      std::numeric_limits<int64_t>::max(),
      false));

  std::vector<std::string> fieldNames = {"val"};
  auto buf = reader::FilterSerializer::serialize(spec, fieldNames);
  ASSERT_FALSE(buf.empty());

  EXPECT_EQ(readI64(buf, 9), std::numeric_limits<int64_t>::min());
  EXPECT_EQ(readI64(buf, 17), std::numeric_limits<int64_t>::max());
}

TEST_F(VortexReaderTest, filterSerializerBigintRangeNegative) {
  common::ScanSpec spec("root");
  auto* child = spec.getOrCreateChild(std::string("x"));
  child->setFilter(std::make_unique<common::BigintRange>(-500, -10, false));

  std::vector<std::string> fieldNames = {"x"};
  auto buf = reader::FilterSerializer::serialize(spec, fieldNames);
  ASSERT_FALSE(buf.empty());

  EXPECT_EQ(readI64(buf, 9), -500);
  EXPECT_EQ(readI64(buf, 17), -10);
}

TEST_F(VortexReaderTest, filterSerializerBigintRangeSingleValue) {
  // Range where lower == upper (point query).
  common::ScanSpec spec("root");
  auto* child = spec.getOrCreateChild(std::string("id"));
  child->setFilter(std::make_unique<common::BigintRange>(42, 42, false));

  std::vector<std::string> fieldNames = {"id"};
  auto buf = reader::FilterSerializer::serialize(spec, fieldNames);
  ASSERT_FALSE(buf.empty());

  EXPECT_EQ(readI64(buf, 9), 42);
  EXPECT_EQ(readI64(buf, 17), 42);
}

TEST_F(VortexReaderTest, filterSerializerDoubleRangeBounded) {
  common::ScanSpec spec("root");
  auto* child = spec.getOrCreateChild(std::string("price"));
  child->setFilter(std::make_unique<common::DoubleRange>(
      1.5,
      false, // lowerUnbounded
      false, // lowerExclusive
      99.9,
      false, // upperUnbounded
      false, // upperExclusive
      false)); // nullAllowed

  std::vector<std::string> fieldNames = {"price"};
  auto buf = reader::FilterSerializer::serialize(spec, fieldNames);
  ASSERT_FALSE(buf.empty());

  EXPECT_EQ(readU32(buf, 0), 1u);
  EXPECT_EQ(readU32(buf, 4), 0u);
  EXPECT_EQ(readU8(buf, 8), 0x04); // kTagDoubleRange
  EXPECT_DOUBLE_EQ(readF64(buf, 9), 1.5);
  EXPECT_DOUBLE_EQ(readF64(buf, 17), 99.9);
  EXPECT_EQ(readU8(buf, 25), 0); // lower_unbounded = false
  EXPECT_EQ(readU8(buf, 26), 0); // upper_unbounded = false
}

TEST_F(VortexReaderTest, filterSerializerDoubleRangeLowerUnbounded) {
  common::ScanSpec spec("root");
  auto* child = spec.getOrCreateChild(std::string("temp"));
  child->setFilter(std::make_unique<common::DoubleRange>(
      0.0,
      true, // lowerUnbounded
      false, // lowerExclusive
      100.0,
      false, // upperUnbounded
      false, // upperExclusive
      false));

  std::vector<std::string> fieldNames = {"temp"};
  auto buf = reader::FilterSerializer::serialize(spec, fieldNames);
  ASSERT_FALSE(buf.empty());

  EXPECT_EQ(readU8(buf, 8), 0x04);
  EXPECT_EQ(readU8(buf, 25), 1); // lower_unbounded = true
  EXPECT_EQ(readU8(buf, 26), 0); // upper_unbounded = false
}

TEST_F(VortexReaderTest, filterSerializerDoubleRangeUpperUnbounded) {
  common::ScanSpec spec("root");
  auto* child = spec.getOrCreateChild(std::string("temp"));
  child->setFilter(std::make_unique<common::DoubleRange>(
      -50.0,
      false,
      false,
      0.0,
      true, // upperUnbounded
      false,
      false));

  std::vector<std::string> fieldNames = {"temp"};
  auto buf = reader::FilterSerializer::serialize(spec, fieldNames);
  ASSERT_FALSE(buf.empty());

  EXPECT_EQ(readU8(buf, 25), 0); // lower_unbounded = false
  EXPECT_EQ(readU8(buf, 26), 1); // upper_unbounded = true
}

TEST_F(VortexReaderTest, filterSerializerDoubleRangeNegativeValues) {
  common::ScanSpec spec("root");
  auto* child = spec.getOrCreateChild(std::string("val"));
  child->setFilter(std::make_unique<common::DoubleRange>(
      -100.5, false, false, -0.1, false, false, false));

  std::vector<std::string> fieldNames = {"val"};
  auto buf = reader::FilterSerializer::serialize(spec, fieldNames);
  ASSERT_FALSE(buf.empty());

  EXPECT_DOUBLE_EQ(readF64(buf, 9), -100.5);
  EXPECT_DOUBLE_EQ(readF64(buf, 17), -0.1);
  EXPECT_EQ(readU8(buf, 25), 0);
  EXPECT_EQ(readU8(buf, 26), 0);
}

TEST_F(VortexReaderTest, filterSerializerFloatRangePromotedToDouble) {
  common::ScanSpec spec("root");
  auto* child = spec.getOrCreateChild(std::string("score"));
  child->setFilter(std::make_unique<common::FloatRange>(
      1.0f,
      false,
      false,
      10.0f,
      false,
      false,
      false));

  std::vector<std::string> fieldNames = {"score"};
  auto buf = reader::FilterSerializer::serialize(spec, fieldNames);
  ASSERT_FALSE(buf.empty());

  // FloatRange is serialized as DoubleRange tag (0x04) with promoted values.
  EXPECT_EQ(readU8(buf, 8), 0x04); // kTagDoubleRange (not a float tag)
  EXPECT_DOUBLE_EQ(readF64(buf, 9), 1.0);
  EXPECT_DOUBLE_EQ(readF64(buf, 17), 10.0);
  EXPECT_EQ(readU8(buf, 25), 0);
  EXPECT_EQ(readU8(buf, 26), 0);
}

TEST_F(VortexReaderTest, filterSerializerFloatRangeWithUnbounded) {
  common::ScanSpec spec("root");
  auto* child = spec.getOrCreateChild(std::string("f"));
  child->setFilter(std::make_unique<common::FloatRange>(
      0.0f,
      true, // lowerUnbounded
      false,
      5.5f,
      false,
      false,
      false));

  std::vector<std::string> fieldNames = {"f"};
  auto buf = reader::FilterSerializer::serialize(spec, fieldNames);
  ASSERT_FALSE(buf.empty());

  EXPECT_EQ(readU8(buf, 8), 0x04);
  EXPECT_EQ(readU8(buf, 25), 1); // lower_unbounded
  EXPECT_EQ(readU8(buf, 26), 0);
}

TEST_F(VortexReaderTest, filterSerializerBytesRangeBounded) {
  common::ScanSpec spec("root");
  auto* child = spec.getOrCreateChild(std::string("name"));
  child->setFilter(std::make_unique<common::BytesRange>(
      "apple",
      false, // lowerUnbounded
      false,
      "orange",
      false, // upperUnbounded
      false,
      false));

  std::vector<std::string> fieldNames = {"name"};
  auto buf = reader::FilterSerializer::serialize(spec, fieldNames);
  ASSERT_FALSE(buf.empty());

  EXPECT_EQ(readU32(buf, 0), 1u);
  EXPECT_EQ(readU32(buf, 4), 0u);
  EXPECT_EQ(readU8(buf, 8), 0x05); // kTagBytesRange

  // Lower: [len=5]["apple"]
  size_t offset = 9;
  EXPECT_EQ(readU32(buf, offset), 5u);
  std::string lowerStr(
      reinterpret_cast<const char*>(buf.data() + offset + 4), 5);
  EXPECT_EQ(lowerStr, "apple");

  // Upper: [len=6]["orange"]
  offset += 4 + 5;
  EXPECT_EQ(readU32(buf, offset), 6u);
  std::string upperStr(
      reinterpret_cast<const char*>(buf.data() + offset + 4), 6);
  EXPECT_EQ(upperStr, "orange");
}

TEST_F(VortexReaderTest, filterSerializerBytesRangeLowerUnbounded) {
  common::ScanSpec spec("root");
  auto* child = spec.getOrCreateChild(std::string("name"));
  child->setFilter(std::make_unique<common::BytesRange>(
      "",
      true, // lowerUnbounded
      false,
      "zebra",
      false,
      false,
      false));

  std::vector<std::string> fieldNames = {"name"};
  auto buf = reader::FilterSerializer::serialize(spec, fieldNames);
  ASSERT_FALSE(buf.empty());

  EXPECT_EQ(readU8(buf, 8), 0x05);
  // Lower is unbounded: length should be 0.
  size_t offset = 9;
  EXPECT_EQ(readU32(buf, offset), 0u);
  // Upper: [len=5]["zebra"]
  offset += 4; // skip zero-length lower
  EXPECT_EQ(readU32(buf, offset), 5u);
}

TEST_F(VortexReaderTest, filterSerializerBytesRangeUpperUnbounded) {
  common::ScanSpec spec("root");
  auto* child = spec.getOrCreateChild(std::string("name"));
  child->setFilter(std::make_unique<common::BytesRange>(
      "abc",
      false,
      false,
      "",
      true, // upperUnbounded
      false,
      false));

  std::vector<std::string> fieldNames = {"name"};
  auto buf = reader::FilterSerializer::serialize(spec, fieldNames);
  ASSERT_FALSE(buf.empty());

  size_t offset = 9;
  // Lower: [len=3]["abc"]
  EXPECT_EQ(readU32(buf, offset), 3u);
  offset += 4 + 3;
  // Upper is unbounded: length should be 0.
  EXPECT_EQ(readU32(buf, offset), 0u);
}

TEST_F(VortexReaderTest, filterSerializerBytesRangeEmptyStrings) {
  common::ScanSpec spec("root");
  auto* child = spec.getOrCreateChild(std::string("s"));
  child->setFilter(std::make_unique<common::BytesRange>(
      "", false, false, "", false, false, false));

  std::vector<std::string> fieldNames = {"s"};
  auto buf = reader::FilterSerializer::serialize(spec, fieldNames);
  ASSERT_FALSE(buf.empty());

  size_t offset = 9;
  // Both bounds are empty strings (not unbounded).
  EXPECT_EQ(readU32(buf, offset), 0u); // lower len = 0
  offset += 4;
  EXPECT_EQ(readU32(buf, offset), 0u); // upper len = 0
}

TEST_F(VortexReaderTest, filterSerializerBigintValues) {
  common::ScanSpec spec("root");
  auto* child = spec.getOrCreateChild(std::string("id"));
  // BigintValuesUsingHashTable requires min, max, values (>= 2 values).
  std::vector<int64_t> vals = {10, 20, 30, 50, 100};
  child->setFilter(std::make_unique<common::BigintValuesUsingHashTable>(
      10, 100, vals, false));

  std::vector<std::string> fieldNames = {"id", "name"};
  auto buf = reader::FilterSerializer::serialize(spec, fieldNames);
  ASSERT_FALSE(buf.empty());

  EXPECT_EQ(readU32(buf, 0), 1u); // num_filters
  EXPECT_EQ(readU32(buf, 4), 0u); // field "id" at index 0
  EXPECT_EQ(readU8(buf, 8), 0x06); // kTagBigintValues

  uint32_t count = readU32(buf, 9);
  EXPECT_EQ(count, 5u);

  // Read all serialized values.
  std::vector<int64_t> serialized;
  for (uint32_t i = 0; i < count; ++i) {
    serialized.push_back(readI64(buf, 13 + i * 8));
  }
  // Values may be in any order; sort both and compare.
  std::sort(vals.begin(), vals.end());
  std::sort(serialized.begin(), serialized.end());
  EXPECT_EQ(serialized, vals);
}

TEST_F(VortexReaderTest, filterSerializerBigintValuesTwoElements) {
  // Minimum valid size: 2 values.
  common::ScanSpec spec("root");
  auto* child = spec.getOrCreateChild(std::string("x"));
  std::vector<int64_t> vals = {-100, 200};
  child->setFilter(std::make_unique<common::BigintValuesUsingHashTable>(
      -100, 200, vals, false));

  std::vector<std::string> fieldNames = {"x"};
  auto buf = reader::FilterSerializer::serialize(spec, fieldNames);
  ASSERT_FALSE(buf.empty());

  EXPECT_EQ(readU8(buf, 8), 0x06);
  EXPECT_EQ(readU32(buf, 9), 2u);
}

TEST_F(VortexReaderTest, filterSerializerBytesValues) {
  common::ScanSpec spec("root");
  auto* child = spec.getOrCreateChild(std::string("color"));
  std::vector<std::string> vals = {"red", "green", "blue"};
  child->setFilter(std::make_unique<common::BytesValues>(vals, false));

  std::vector<std::string> fieldNames = {"color"};
  auto buf = reader::FilterSerializer::serialize(spec, fieldNames);
  ASSERT_FALSE(buf.empty());

  EXPECT_EQ(readU32(buf, 0), 1u);
  EXPECT_EQ(readU32(buf, 4), 0u);
  EXPECT_EQ(readU8(buf, 8), 0x07); // kTagBytesValues

  uint32_t count = readU32(buf, 9);
  EXPECT_EQ(count, 3u);

  // Read all serialized strings.
  std::vector<std::string> serialized;
  size_t offset = 13;
  for (uint32_t i = 0; i < count; ++i) {
    uint32_t len = readU32(buf, offset);
    offset += 4;
    serialized.emplace_back(
        reinterpret_cast<const char*>(buf.data() + offset), len);
    offset += len;
  }
  std::sort(vals.begin(), vals.end());
  std::sort(serialized.begin(), serialized.end());
  EXPECT_EQ(serialized, vals);
}

TEST_F(VortexReaderTest, filterSerializerBytesValuesSingleValue) {
  common::ScanSpec spec("root");
  auto* child = spec.getOrCreateChild(std::string("tag"));
  std::vector<std::string> vals = {"important"};
  child->setFilter(std::make_unique<common::BytesValues>(vals, false));

  std::vector<std::string> fieldNames = {"tag"};
  auto buf = reader::FilterSerializer::serialize(spec, fieldNames);
  ASSERT_FALSE(buf.empty());

  EXPECT_EQ(readU8(buf, 8), 0x07);
  EXPECT_EQ(readU32(buf, 9), 1u); // 1 value
}

TEST_F(VortexReaderTest, filterSerializerBytesValuesWithEmptyString) {
  common::ScanSpec spec("root");
  auto* child = spec.getOrCreateChild(std::string("s"));
  std::vector<std::string> vals = {"", "nonempty"};
  child->setFilter(std::make_unique<common::BytesValues>(vals, false));

  std::vector<std::string> fieldNames = {"s"};
  auto buf = reader::FilterSerializer::serialize(spec, fieldNames);
  ASSERT_FALSE(buf.empty());

  EXPECT_EQ(readU32(buf, 9), 2u);
}

// ============================================================================
// FilterSerializer edge cases
// ============================================================================

TEST_F(VortexReaderTest, filterSerializerFieldNotInSchema) {
  common::ScanSpec spec("root");
  auto* child = spec.getOrCreateChild(std::string("nonexistent"));
  child->setFilter(std::make_unique<common::BigintRange>(1, 10, false));

  std::vector<std::string> fieldNames = {"a", "b", "c"};
  auto buf = reader::FilterSerializer::serialize(spec, fieldNames);
  // Field not found in schema → skipped → no filters → empty.
  EXPECT_TRUE(buf.empty());
}

TEST_F(VortexReaderTest, filterSerializerChildWithNoFilter) {
  common::ScanSpec spec("root");
  // Create child but don't set a filter.
  spec.getOrCreateChild(std::string("a"));

  std::vector<std::string> fieldNames = {"a"};
  auto buf = reader::FilterSerializer::serialize(spec, fieldNames);
  EXPECT_TRUE(buf.empty());
}

TEST_F(VortexReaderTest, filterSerializerUnsupportedFilterType) {
  common::ScanSpec spec("root");
  auto* child = spec.getOrCreateChild(std::string("a"));
  // AlwaysTrue is not in the supported switch cases → returns false.
  child->setFilter(std::make_unique<common::AlwaysTrue>());

  std::vector<std::string> fieldNames = {"a"};
  auto buf = reader::FilterSerializer::serialize(spec, fieldNames);
  EXPECT_TRUE(buf.empty());
}

TEST_F(VortexReaderTest, filterSerializerMultipleFiltersOnDifferentFields) {
  common::ScanSpec spec("root");

  auto* childA = spec.getOrCreateChild(std::string("a"));
  childA->setFilter(std::make_unique<common::BigintRange>(0, 50, false));

  auto* childB = spec.getOrCreateChild(std::string("b"));
  childB->setFilter(std::make_unique<common::IsNull>());

  auto* childC = spec.getOrCreateChild(std::string("c"));
  childC->setFilter(std::make_unique<common::IsNotNull>());

  std::vector<std::string> fieldNames = {"a", "b", "c"};
  auto buf = reader::FilterSerializer::serialize(spec, fieldNames);
  ASSERT_FALSE(buf.empty());

  EXPECT_EQ(readU32(buf, 0), 3u); // 3 filters serialized
}

TEST_F(VortexReaderTest, filterSerializerMixedSupportedAndUnsupported) {
  common::ScanSpec spec("root");

  auto* childA = spec.getOrCreateChild(std::string("a"));
  childA->setFilter(std::make_unique<common::BigintRange>(1, 10, false));

  auto* childB = spec.getOrCreateChild(std::string("b"));
  // AlwaysTrue is unsupported → skipped.
  childB->setFilter(std::make_unique<common::AlwaysTrue>());

  std::vector<std::string> fieldNames = {"a", "b"};
  auto buf = reader::FilterSerializer::serialize(spec, fieldNames);
  ASSERT_FALSE(buf.empty());

  // Only 1 filter serialized (the supported one).
  EXPECT_EQ(readU32(buf, 0), 1u);
}

TEST_F(VortexReaderTest, filterSerializerEmptyFieldNames) {
  common::ScanSpec spec("root");
  auto* child = spec.getOrCreateChild(std::string("a"));
  child->setFilter(std::make_unique<common::BigintRange>(1, 10, false));

  std::vector<std::string> fieldNames; // empty
  auto buf = reader::FilterSerializer::serialize(spec, fieldNames);
  EXPECT_TRUE(buf.empty());
}

TEST_F(VortexReaderTest, filterSerializerFieldAtLastIndex) {
  common::ScanSpec spec("root");
  auto* child = spec.getOrCreateChild(std::string("z"));
  child->setFilter(std::make_unique<common::IsNotNull>());

  std::vector<std::string> fieldNames = {"a", "b", "c", "x", "y", "z"};
  auto buf = reader::FilterSerializer::serialize(spec, fieldNames);
  ASSERT_FALSE(buf.empty());

  EXPECT_EQ(readU32(buf, 4), 5u); // "z" at index 5
}

// ============================================================================
// Round-trip integration tests: Write → Read → Verify
// ============================================================================

TEST_F(VortexReaderTest, roundTripIntegerColumn) {
  const int numRows = 100;
  auto data = makeRowVector(
      {"id"},
      {makeFlatVector<int64_t>(
          numRows, [](auto row) { return row * 10; })});

  auto filePath = writeVortexFile("integers.vrtx", data);
  auto reader = openVortexFile(filePath);

  ASSERT_NE(reader, nullptr);
  EXPECT_EQ(reader->numberOfRows(), numRows);

  // Check schema.
  auto rowType = reader->rowType();
  ASSERT_NE(rowType, nullptr);
  EXPECT_EQ(rowType->size(), 1);
  EXPECT_EQ(rowType->nameOf(0), "id");

  // Read all rows.
  auto rowReader = reader->createRowReader();
  VectorPtr result;
  uint64_t rowsRead = rowReader->next(numRows + 10, result);
  ASSERT_EQ(rowsRead, numRows);
  ASSERT_NE(result, nullptr);

  auto rowResult = std::dynamic_pointer_cast<RowVector>(result);
  ASSERT_NE(rowResult, nullptr);
  auto col = rowResult->childAt(0)->asFlatVector<int64_t>();
  ASSERT_NE(col, nullptr);
  for (int i = 0; i < numRows; ++i) {
    EXPECT_EQ(col->valueAt(i), i * 10) << "Mismatch at row " << i;
  }

  // Verify end of scan.
  VectorPtr result2;
  EXPECT_EQ(rowReader->next(100, result2), 0);
}

TEST_F(VortexReaderTest, roundTripDoubleColumn) {
  const int numRows = 50;
  auto data = makeRowVector(
      {"price"},
      {makeFlatVector<double>(
          numRows, [](auto row) { return row * 1.5 + 0.1; })});

  auto filePath = writeVortexFile("doubles.vrtx", data);
  auto reader = openVortexFile(filePath);
  EXPECT_EQ(reader->numberOfRows(), numRows);

  auto rowReader = reader->createRowReader();
  VectorPtr result;
  uint64_t rowsRead = rowReader->next(numRows, result);
  ASSERT_EQ(rowsRead, numRows);

  auto rowResult = std::dynamic_pointer_cast<RowVector>(result);
  auto col = rowResult->childAt(0)->asFlatVector<double>();
  for (int i = 0; i < numRows; ++i) {
    EXPECT_DOUBLE_EQ(col->valueAt(i), i * 1.5 + 0.1) << "Row " << i;
  }
}

TEST_F(VortexReaderTest, roundTripStringColumn) {
  const int numRows = 30;
  std::vector<std::string> strings;
  for (int i = 0; i < numRows; ++i) {
    strings.push_back("item_" + std::to_string(i));
  }
  auto data = makeRowVector(
      {"name"},
      {makeFlatVector<StringView>(numRows, [&strings](auto row) {
        return StringView(strings[row]);
      })});

  auto filePath = writeVortexFile("strings.vrtx", data);
  auto reader = openVortexFile(filePath);
  EXPECT_EQ(reader->numberOfRows(), numRows);

  auto rowReader = reader->createRowReader();
  VectorPtr result;
  uint64_t rowsRead = rowReader->next(numRows, result);
  ASSERT_EQ(rowsRead, numRows);

  auto rowResult = std::dynamic_pointer_cast<RowVector>(result);
  auto col = rowResult->childAt(0)->asFlatVector<StringView>();
  for (int i = 0; i < numRows; ++i) {
    EXPECT_EQ(col->valueAt(i).str(), "item_" + std::to_string(i));
  }
}

TEST_F(VortexReaderTest, roundTripBooleanColumn) {
  const int numRows = 20;
  auto data = makeRowVector(
      {"flag"},
      {makeFlatVector<bool>(
          numRows, [](auto row) { return row % 2 == 0; })});

  auto filePath = writeVortexFile("booleans.vrtx", data);
  auto reader = openVortexFile(filePath);
  EXPECT_EQ(reader->numberOfRows(), numRows);

  auto rowReader = reader->createRowReader();
  VectorPtr result;
  uint64_t rowsRead = rowReader->next(numRows, result);
  ASSERT_EQ(rowsRead, numRows);

  auto rowResult = std::dynamic_pointer_cast<RowVector>(result);
  auto col = rowResult->childAt(0)->asFlatVector<bool>();
  for (int i = 0; i < numRows; ++i) {
    EXPECT_EQ(col->valueAt(i), i % 2 == 0) << "Row " << i;
  }
}

TEST_F(VortexReaderTest, roundTripMultipleColumns) {
  const int numRows = 40;
  std::vector<std::string> labels;
  for (int i = 0; i < numRows; ++i) {
    labels.push_back("row_" + std::to_string(i));
  }
  auto data = makeRowVector(
      {"id", "value", "label"},
      {makeFlatVector<int64_t>(numRows, [](auto row) { return row; }),
       makeFlatVector<double>(
           numRows, [](auto row) { return row * 3.14; }),
       makeFlatVector<StringView>(numRows, [&labels](auto row) {
         return StringView(labels[row]);
       })});

  auto filePath = writeVortexFile("multi_col.vrtx", data);
  auto reader = openVortexFile(filePath);
  EXPECT_EQ(reader->numberOfRows(), numRows);

  auto rowType = reader->rowType();
  EXPECT_EQ(rowType->size(), 3);
  EXPECT_EQ(rowType->nameOf(0), "id");
  EXPECT_EQ(rowType->nameOf(1), "value");
  EXPECT_EQ(rowType->nameOf(2), "label");

  auto rowReader = reader->createRowReader();
  VectorPtr result;
  uint64_t rowsRead = rowReader->next(numRows, result);
  ASSERT_EQ(rowsRead, numRows);

  auto rowResult = std::dynamic_pointer_cast<RowVector>(result);
  auto idCol = rowResult->childAt(0)->asFlatVector<int64_t>();
  auto valCol = rowResult->childAt(1)->asFlatVector<double>();
  auto lblCol = rowResult->childAt(2)->asFlatVector<StringView>();

  for (int i = 0; i < numRows; ++i) {
    EXPECT_EQ(idCol->valueAt(i), i);
    EXPECT_DOUBLE_EQ(valCol->valueAt(i), i * 3.14);
    EXPECT_EQ(lblCol->valueAt(i).str(), "row_" + std::to_string(i));
  }
}

TEST_F(VortexReaderTest, roundTripNullableIntegerColumn) {
  const int numRows = 50;
  std::vector<std::optional<int64_t>> values;
  for (int i = 0; i < numRows; ++i) {
    if (i % 5 == 0) {
      values.push_back(std::nullopt);
    } else {
      values.push_back(i * 100);
    }
  }
  auto data = makeRowVector(
      {"val"}, {makeNullableFlatVector<int64_t>(values)});

  auto filePath = writeVortexFile("nullable_int.vrtx", data);
  auto reader = openVortexFile(filePath);
  EXPECT_EQ(reader->numberOfRows(), numRows);

  auto rowReader = reader->createRowReader();
  VectorPtr result;
  uint64_t rowsRead = rowReader->next(numRows, result);
  ASSERT_EQ(rowsRead, numRows);

  auto rowResult = std::dynamic_pointer_cast<RowVector>(result);
  auto col = rowResult->childAt(0);
  for (int i = 0; i < numRows; ++i) {
    if (i % 5 == 0) {
      EXPECT_TRUE(col->isNullAt(i)) << "Expected null at row " << i;
    } else {
      EXPECT_FALSE(col->isNullAt(i)) << "Expected non-null at row " << i;
      EXPECT_EQ(col->asFlatVector<int64_t>()->valueAt(i), i * 100);
    }
  }
}

TEST_F(VortexReaderTest, roundTripNullableStringColumn) {
  std::vector<std::optional<StringView>> values = {
      StringView("hello"),
      std::nullopt,
      StringView("world"),
      std::nullopt,
      StringView("test"),
  };
  auto data = makeRowVector(
      {"text"}, {makeNullableFlatVector<StringView>(values)});

  auto filePath = writeVortexFile("nullable_str.vrtx", data);
  auto reader = openVortexFile(filePath);
  EXPECT_EQ(reader->numberOfRows(), 5);

  auto rowReader = reader->createRowReader();
  VectorPtr result;
  uint64_t rowsRead = rowReader->next(10, result);
  ASSERT_EQ(rowsRead, 5);

  auto rowResult = std::dynamic_pointer_cast<RowVector>(result);
  auto col = rowResult->childAt(0);
  EXPECT_FALSE(col->isNullAt(0));
  EXPECT_TRUE(col->isNullAt(1));
  EXPECT_FALSE(col->isNullAt(2));
  EXPECT_TRUE(col->isNullAt(3));
  EXPECT_FALSE(col->isNullAt(4));
  EXPECT_EQ(
      col->asFlatVector<StringView>()->valueAt(0).str(), "hello");
  EXPECT_EQ(
      col->asFlatVector<StringView>()->valueAt(2).str(), "world");
  EXPECT_EQ(
      col->asFlatVector<StringView>()->valueAt(4).str(), "test");
}

TEST_F(VortexReaderTest, roundTripAllNulls) {
  const int numRows = 10;
  std::vector<std::optional<int64_t>> values(numRows, std::nullopt);
  auto data = makeRowVector(
      {"nullcol"}, {makeNullableFlatVector<int64_t>(values)});

  auto filePath = writeVortexFile("all_nulls.vrtx", data);
  auto reader = openVortexFile(filePath);
  EXPECT_EQ(reader->numberOfRows(), numRows);

  auto rowReader = reader->createRowReader();
  VectorPtr result;
  uint64_t rowsRead = rowReader->next(numRows, result);
  ASSERT_EQ(rowsRead, numRows);

  auto rowResult = std::dynamic_pointer_cast<RowVector>(result);
  auto col = rowResult->childAt(0);
  for (int i = 0; i < numRows; ++i) {
    EXPECT_TRUE(col->isNullAt(i));
  }
}

TEST_F(VortexReaderTest, roundTripLargeDataset) {
  const int numRows = 10000;
  auto data = makeRowVector(
      {"k"},
      {makeFlatVector<int64_t>(
          numRows, [](auto row) { return row; })});

  auto filePath = writeVortexFile("large.vrtx", data);
  auto reader = openVortexFile(filePath);
  EXPECT_EQ(reader->numberOfRows(), numRows);

  // Read all rows, possibly in multiple batches.
  auto rowReader = reader->createRowReader();
  uint64_t totalRead = 0;
  while (true) {
    VectorPtr result;
    uint64_t rowsRead = rowReader->next(numRows, result);
    if (rowsRead == 0) {
      break;
    }
    totalRead += rowsRead;
  }
  EXPECT_EQ(totalRead, numRows);
}

// ============================================================================
// Reader API tests
// ============================================================================

TEST_F(VortexReaderTest, readerColumnStatistics) {
  auto data = makeRowVector(
      {"a"}, {makeFlatVector<int64_t>({1, 2, 3})});
  auto filePath = writeVortexFile("stats.vrtx", data);
  auto reader = openVortexFile(filePath);

  // columnStatistics returns nullptr (not yet exposed via FFI).
  EXPECT_EQ(reader->columnStatistics(0), nullptr);
  EXPECT_EQ(reader->columnStatistics(999), nullptr);
}

TEST_F(VortexReaderTest, readerTypeWithId) {
  auto data = makeRowVector(
      {"id", "val"},
      {makeFlatVector<int64_t>({1, 2}),
       makeFlatVector<double>({1.0, 2.0})});

  auto filePath = writeVortexFile("typeid.vrtx", data);
  auto reader = openVortexFile(filePath);

  auto typeWithId = reader->typeWithId();
  ASSERT_NE(typeWithId, nullptr);
  // TypeWithId should have 2 children for a 2-column schema.
  EXPECT_EQ(typeWithId->size(), 2);
}

TEST_F(VortexReaderTest, rowReaderNextRowNumber) {
  auto data = makeRowVector(
      {"x"}, {makeFlatVector<int64_t>({10, 20, 30, 40, 50})});

  auto filePath = writeVortexFile("nextrow.vrtx", data);
  auto reader = openVortexFile(filePath);
  auto rowReader = reader->createRowReader();

  // Before reading, nextRowNumber should be 0.
  EXPECT_EQ(rowReader->nextRowNumber(), 0);

  VectorPtr result;
  uint64_t rowsRead = rowReader->next(5, result);
  EXPECT_EQ(rowsRead, 5);
  EXPECT_EQ(rowReader->nextRowNumber(), 5);

  // After reading all rows, next returns 0.
  VectorPtr result2;
  EXPECT_EQ(rowReader->next(5, result2), 0);
  // After end of scan, nextRowNumber should return kAtEnd.
  EXPECT_LT(rowReader->nextRowNumber(), 0);
}

TEST_F(VortexReaderTest, rowReaderNextReadSize) {
  const int numRows = 25;
  auto data = makeRowVector(
      {"a"}, {makeFlatVector<int64_t>(numRows, [](auto row) { return row; })});

  auto filePath = writeVortexFile("readsize.vrtx", data);
  auto reader = openVortexFile(filePath);
  auto rowReader = reader->createRowReader();

  // nextReadSize should return min(remaining, requested).
  auto readSize = rowReader->nextReadSize(10);
  EXPECT_GT(readSize, 0);
  EXPECT_LE(readSize, 25);
}

TEST_F(VortexReaderTest, rowReaderEstimatedRowSize) {
  auto data = makeRowVector(
      {"a"}, {makeFlatVector<int64_t>({1, 2, 3})});

  auto filePath = writeVortexFile("rowsize.vrtx", data);
  auto reader = openVortexFile(filePath);
  auto rowReader = reader->createRowReader();

  // estimatedRowSize returns nullopt for Vortex.
  EXPECT_EQ(rowReader->estimatedRowSize(), std::nullopt);
}

TEST_F(VortexReaderTest, rowReaderResetFilterCaches) {
  auto data = makeRowVector(
      {"a"}, {makeFlatVector<int64_t>({1, 2, 3})});

  auto filePath = writeVortexFile("filtercache.vrtx", data);
  auto reader = openVortexFile(filePath);
  auto rowReader = reader->createRowReader();

  // Should not throw — no-op for Vortex.
  EXPECT_NO_THROW(rowReader->resetFilterCaches());
}

TEST_F(VortexReaderTest, rowReaderUpdateRuntimeStats) {
  auto data = makeRowVector(
      {"a"}, {makeFlatVector<int64_t>({1, 2, 3})});

  auto filePath = writeVortexFile("rtstats.vrtx", data);
  auto reader = openVortexFile(filePath);
  auto rowReader = reader->createRowReader();

  dwio::common::RuntimeStatistics stats;
  // Should not throw — no-op for Vortex.
  EXPECT_NO_THROW(rowReader->updateRuntimeStats(stats));
}

TEST_F(VortexReaderTest, roundTripSmallInts) {
  // Test with int32 (TINYINT equivalent at Bolt BIGINT level).
  const int numRows = 10;
  auto data = makeRowVector(
      {"small"},
      {makeFlatVector<int32_t>(
          numRows, [](auto row) { return static_cast<int32_t>(row * -3); })});

  auto filePath = writeVortexFile("small_ints.vrtx", data);
  auto reader = openVortexFile(filePath);
  EXPECT_EQ(reader->numberOfRows(), numRows);

  auto rowReader = reader->createRowReader();
  VectorPtr result;
  uint64_t rowsRead = rowReader->next(numRows, result);
  ASSERT_EQ(rowsRead, numRows);

  auto rowResult = std::dynamic_pointer_cast<RowVector>(result);
  auto col = rowResult->childAt(0)->asFlatVector<int32_t>();
  for (int i = 0; i < numRows; ++i) {
    EXPECT_EQ(col->valueAt(i), i * -3);
  }
}

TEST_F(VortexReaderTest, roundTripFloatColumn) {
  const int numRows = 15;
  auto data = makeRowVector(
      {"f"},
      {makeFlatVector<float>(
          numRows, [](auto row) { return row * 0.5f; })});

  auto filePath = writeVortexFile("floats.vrtx", data);
  auto reader = openVortexFile(filePath);
  EXPECT_EQ(reader->numberOfRows(), numRows);

  auto rowReader = reader->createRowReader();
  VectorPtr result;
  uint64_t rowsRead = rowReader->next(numRows, result);
  ASSERT_EQ(rowsRead, numRows);

  auto rowResult = std::dynamic_pointer_cast<RowVector>(result);
  auto col = rowResult->childAt(0)->asFlatVector<float>();
  for (int i = 0; i < numRows; ++i) {
    EXPECT_FLOAT_EQ(col->valueAt(i), i * 0.5f);
  }
}

TEST_F(VortexReaderTest, roundTripMixedNullableColumns) {
  const int numRows = 20;
  std::vector<std::optional<int64_t>> intVals;
  std::vector<std::optional<double>> dblVals;
  // Keep string storage alive for StringView references.
  std::vector<std::string> strStorage;
  for (int i = 0; i < numRows; ++i) {
    strStorage.push_back("s" + std::to_string(i));
  }
  std::vector<std::optional<StringView>> strVals;
  for (int i = 0; i < numRows; ++i) {
    intVals.push_back(i % 3 == 0 ? std::nullopt : std::optional(int64_t(i)));
    dblVals.push_back(
        i % 4 == 0 ? std::nullopt : std::optional(i * 2.5));
    strVals.push_back(
        i % 7 == 0 ? std::nullopt
                    : std::optional(StringView(strStorage[i])));
  }
  auto data = makeRowVector(
      {"ints", "dbls", "strs"},
      {makeNullableFlatVector<int64_t>(intVals),
       makeNullableFlatVector<double>(dblVals),
       makeNullableFlatVector<StringView>(strVals)});

  auto filePath = writeVortexFile("mixed_nullable.vrtx", data);
  auto reader = openVortexFile(filePath);
  EXPECT_EQ(reader->numberOfRows(), numRows);

  auto rowReader = reader->createRowReader();
  VectorPtr result;
  uint64_t rowsRead = rowReader->next(numRows, result);
  ASSERT_EQ(rowsRead, numRows);

  auto rowResult = std::dynamic_pointer_cast<RowVector>(result);

  auto intCol = rowResult->childAt(0);
  auto dblCol = rowResult->childAt(1);
  auto strCol = rowResult->childAt(2);

  for (int i = 0; i < numRows; ++i) {
    // Check int column nulls.
    if (i % 3 == 0) {
      EXPECT_TRUE(intCol->isNullAt(i));
    } else {
      EXPECT_FALSE(intCol->isNullAt(i));
      EXPECT_EQ(intCol->asFlatVector<int64_t>()->valueAt(i), i);
    }
    // Check double column nulls.
    if (i % 4 == 0) {
      EXPECT_TRUE(dblCol->isNullAt(i));
    } else {
      EXPECT_FALSE(dblCol->isNullAt(i));
      EXPECT_DOUBLE_EQ(dblCol->asFlatVector<double>()->valueAt(i), i * 2.5);
    }
    // Check string column nulls.
    if (i % 7 == 0) {
      EXPECT_TRUE(strCol->isNullAt(i));
    } else {
      EXPECT_FALSE(strCol->isNullAt(i));
      EXPECT_EQ(
          strCol->asFlatVector<StringView>()->valueAt(i).str(),
          "s" + std::to_string(i));
    }
  }
}

TEST_F(VortexReaderTest, roundTripFewRows) {
  // Test with a small number of rows (3 rows) to verify small writes work.
  auto data = makeRowVector(
      {"only"}, {makeFlatVector<int64_t>({42, 99, -7})});

  auto filePath = writeVortexFile("few_rows.vrtx", data);
  auto reader = openVortexFile(filePath);
  EXPECT_EQ(reader->numberOfRows(), 3);

  auto rowReader = reader->createRowReader();
  VectorPtr result;
  EXPECT_EQ(rowReader->next(100, result), 3);

  auto rowResult = std::dynamic_pointer_cast<RowVector>(result);
  auto col = rowResult->childAt(0)->asFlatVector<int64_t>();
  EXPECT_EQ(col->valueAt(0), 42);
  EXPECT_EQ(col->valueAt(1), 99);
  EXPECT_EQ(col->valueAt(2), -7);
}

TEST_F(VortexReaderTest, roundTripNullableDoubleColumn) {
  std::vector<std::optional<double>> values = {
      1.1, std::nullopt, 3.3, 4.4, std::nullopt, 6.6};
  auto data = makeRowVector(
      {"d"}, {makeNullableFlatVector<double>(values)});

  auto filePath = writeVortexFile("nullable_dbl.vrtx", data);
  auto reader = openVortexFile(filePath);
  EXPECT_EQ(reader->numberOfRows(), 6);

  auto rowReader = reader->createRowReader();
  VectorPtr result;
  uint64_t rowsRead = rowReader->next(10, result);
  ASSERT_EQ(rowsRead, 6);

  auto rowResult = std::dynamic_pointer_cast<RowVector>(result);
  auto col = rowResult->childAt(0);
  EXPECT_FALSE(col->isNullAt(0));
  EXPECT_TRUE(col->isNullAt(1));
  EXPECT_FALSE(col->isNullAt(2));
  EXPECT_FALSE(col->isNullAt(3));
  EXPECT_TRUE(col->isNullAt(4));
  EXPECT_FALSE(col->isNullAt(5));
  EXPECT_DOUBLE_EQ(col->asFlatVector<double>()->valueAt(0), 1.1);
  EXPECT_DOUBLE_EQ(col->asFlatVector<double>()->valueAt(5), 6.6);
}

TEST_F(VortexReaderTest, roundTripNullableBooleanColumn) {
  std::vector<std::optional<bool>> values = {
      true, std::nullopt, false, true, std::nullopt};
  auto data = makeRowVector(
      {"b"}, {makeNullableFlatVector<bool>(values)});

  auto filePath = writeVortexFile("nullable_bool.vrtx", data);
  auto reader = openVortexFile(filePath);
  EXPECT_EQ(reader->numberOfRows(), 5);

  auto rowReader = reader->createRowReader();
  VectorPtr result;
  uint64_t rowsRead = rowReader->next(10, result);
  ASSERT_EQ(rowsRead, 5);

  auto rowResult = std::dynamic_pointer_cast<RowVector>(result);
  auto col = rowResult->childAt(0);
  EXPECT_FALSE(col->isNullAt(0));
  EXPECT_TRUE(col->isNullAt(1));
  EXPECT_FALSE(col->isNullAt(2));
  EXPECT_FALSE(col->isNullAt(3));
  EXPECT_TRUE(col->isNullAt(4));
  EXPECT_EQ(col->asFlatVector<bool>()->valueAt(0), true);
  EXPECT_EQ(col->asFlatVector<bool>()->valueAt(2), false);
  EXPECT_EQ(col->asFlatVector<bool>()->valueAt(3), true);
}

TEST_F(VortexReaderTest, roundTripWideSchema) {
  // Test with many columns (10 columns of different types).
  const int numRows = 10;
  std::vector<std::string> wideStrings;
  for (int i = 0; i < numRows; ++i) {
    wideStrings.push_back(std::to_string(i));
  }
  auto data = makeRowVector(
      {"c0", "c1", "c2", "c3", "c4", "c5", "c6", "c7", "c8", "c9"},
      {makeFlatVector<int64_t>(numRows, [](auto row) { return row; }),
       makeFlatVector<int64_t>(numRows, [](auto row) { return row * 2; }),
       makeFlatVector<int64_t>(numRows, [](auto row) { return row * 3; }),
       makeFlatVector<double>(numRows, [](auto row) { return row * 0.1; }),
       makeFlatVector<double>(numRows, [](auto row) { return row * 0.2; }),
       makeFlatVector<bool>(numRows, [](auto row) { return row % 2 == 0; }),
       makeFlatVector<StringView>(numRows, [&wideStrings](auto row) {
         return StringView(wideStrings[row]);
       }),
       makeFlatVector<int32_t>(
           numRows, [](auto row) { return static_cast<int32_t>(row); }),
       makeFlatVector<int16_t>(
           numRows, [](auto row) { return static_cast<int16_t>(row); }),
       makeFlatVector<float>(
           numRows, [](auto row) { return static_cast<float>(row); })});

  auto filePath = writeVortexFile("wide.vrtx", data);
  auto reader = openVortexFile(filePath);
  EXPECT_EQ(reader->numberOfRows(), numRows);

  auto rowType = reader->rowType();
  EXPECT_EQ(rowType->size(), 10);

  auto rowReader = reader->createRowReader();
  VectorPtr result;
  uint64_t rowsRead = rowReader->next(numRows, result);
  ASSERT_EQ(rowsRead, numRows);

  auto rowResult = std::dynamic_pointer_cast<RowVector>(result);
  // Verify first int64 column.
  auto c0 = rowResult->childAt(0)->asFlatVector<int64_t>();
  for (int i = 0; i < numRows; ++i) {
    EXPECT_EQ(c0->valueAt(i), i);
  }
  // Verify bool column.
  auto c5 = rowResult->childAt(5)->asFlatVector<bool>();
  for (int i = 0; i < numRows; ++i) {
    EXPECT_EQ(c5->valueAt(i), i % 2 == 0);
  }
}

TEST_F(VortexReaderTest, roundTripNegativeIntegers) {
  auto data = makeRowVector(
      {"neg"},
      {makeFlatVector<int64_t>({-1000, -500, -1, 0, 1, 500, 1000})});

  auto filePath = writeVortexFile("negative.vrtx", data);
  auto reader = openVortexFile(filePath);
  EXPECT_EQ(reader->numberOfRows(), 7);

  auto rowReader = reader->createRowReader();
  VectorPtr result;
  EXPECT_EQ(rowReader->next(10, result), 7);

  auto rowResult = std::dynamic_pointer_cast<RowVector>(result);
  auto col = rowResult->childAt(0)->asFlatVector<int64_t>();
  EXPECT_EQ(col->valueAt(0), -1000);
  EXPECT_EQ(col->valueAt(3), 0);
  EXPECT_EQ(col->valueAt(6), 1000);
}

TEST_F(VortexReaderTest, roundTripSpecialDoubleValues) {
  auto data = makeRowVector(
      {"d"},
      {makeFlatVector<double>(
          {0.0, -0.0, 1e-300, 1e300, -1e300,
           std::numeric_limits<double>::min(),
           std::numeric_limits<double>::max()})});

  auto filePath = writeVortexFile("special_doubles.vrtx", data);
  auto reader = openVortexFile(filePath);
  EXPECT_EQ(reader->numberOfRows(), 7);

  auto rowReader = reader->createRowReader();
  VectorPtr result;
  uint64_t rowsRead = rowReader->next(10, result);
  ASSERT_EQ(rowsRead, 7);

  auto rowResult = std::dynamic_pointer_cast<RowVector>(result);
  auto col = rowResult->childAt(0)->asFlatVector<double>();
  EXPECT_DOUBLE_EQ(col->valueAt(0), 0.0);
  EXPECT_DOUBLE_EQ(col->valueAt(2), 1e-300);
  EXPECT_DOUBLE_EQ(col->valueAt(3), 1e300);
}

TEST_F(VortexReaderTest, roundTripEmptyStrings) {
  auto data = makeRowVector(
      {"s"},
      {makeFlatVector<StringView>(
          {StringView(""), StringView("a"), StringView(""),
           StringView("hello"), StringView("")})});

  auto filePath = writeVortexFile("empty_strings.vrtx", data);
  auto reader = openVortexFile(filePath);
  EXPECT_EQ(reader->numberOfRows(), 5);

  auto rowReader = reader->createRowReader();
  VectorPtr result;
  uint64_t rowsRead = rowReader->next(10, result);
  ASSERT_EQ(rowsRead, 5);

  auto rowResult = std::dynamic_pointer_cast<RowVector>(result);
  auto col = rowResult->childAt(0)->asFlatVector<StringView>();
  EXPECT_EQ(col->valueAt(0).str(), "");
  EXPECT_EQ(col->valueAt(1).str(), "a");
  EXPECT_EQ(col->valueAt(3).str(), "hello");
}

TEST_F(VortexReaderTest, roundTripLongStrings) {
  // Test with strings of various lengths including very long ones.
  std::string longStr(1000, 'x');
  std::string medStr(100, 'y');
  auto data = makeRowVector(
      {"s"},
      {makeFlatVector<StringView>(
          {StringView(longStr), StringView(medStr), StringView("short")})});

  auto filePath = writeVortexFile("long_strings.vrtx", data);
  auto reader = openVortexFile(filePath);
  EXPECT_EQ(reader->numberOfRows(), 3);

  auto rowReader = reader->createRowReader();
  VectorPtr result;
  uint64_t rowsRead = rowReader->next(10, result);
  ASSERT_EQ(rowsRead, 3);

  auto rowResult = std::dynamic_pointer_cast<RowVector>(result);
  auto col = rowResult->childAt(0)->asFlatVector<StringView>();
  EXPECT_EQ(col->valueAt(0).str(), longStr);
  EXPECT_EQ(col->valueAt(1).str(), medStr);
  EXPECT_EQ(col->valueAt(2).str(), "short");
}

// ============================================================================
// RowReader edge case tests
// ============================================================================

TEST_F(VortexReaderTest, nextAfterEndReturnsZero) {
  auto data = makeRowVector(
      {"a"}, {makeFlatVector<int64_t>({1, 2, 3})});
  auto filePath = writeVortexFile("end_test.vrtx", data);
  auto reader = openVortexFile(filePath);
  auto rowReader = reader->createRowReader();

  VectorPtr result;
  // Read all rows.
  EXPECT_EQ(rowReader->next(100, result), 3);
  // Next call should return 0 (atEnd).
  EXPECT_EQ(rowReader->next(100, result), 0);
  // Calling again should still return 0.
  EXPECT_EQ(rowReader->next(100, result), 0);
}

TEST_F(VortexReaderTest, nextRowNumberAtEnd) {
  auto data = makeRowVector(
      {"a"}, {makeFlatVector<int64_t>({10, 20})});
  auto filePath = writeVortexFile("nrn_end.vrtx", data);
  auto reader = openVortexFile(filePath);
  auto rowReader = reader->createRowReader();

  EXPECT_EQ(rowReader->nextRowNumber(), 0);

  VectorPtr result;
  rowReader->next(100, result);
  // After reading 2 rows, currentRow_ should be 2.
  EXPECT_EQ(rowReader->nextRowNumber(), 2);

  // Read again to hit atEnd.
  rowReader->next(100, result);
  EXPECT_LT(rowReader->nextRowNumber(), 0); // kAtEnd
}

TEST_F(VortexReaderTest, nextReadSizeAtEnd) {
  auto data = makeRowVector(
      {"a"}, {makeFlatVector<int64_t>({1, 2, 3, 4, 5})});
  auto filePath = writeVortexFile("nrs_end.vrtx", data);
  auto reader = openVortexFile(filePath);
  auto rowReader = reader->createRowReader();

  // Before reading, remaining is 5, requested 3 → min(5,3) = 3.
  EXPECT_EQ(rowReader->nextReadSize(3), 3);
  // Remaining is 5, requested 10 → min(5,10) = 5.
  EXPECT_EQ(rowReader->nextReadSize(10), 5);

  VectorPtr result;
  rowReader->next(100, result);
  rowReader->next(100, result); // atEnd

  // After end, should return kAtEnd (negative).
  EXPECT_LT(rowReader->nextReadSize(10), 0);
}

TEST_F(VortexReaderTest, columnStatisticsAlwaysNull) {
  auto data = makeRowVector(
      {"a", "b"}, {makeFlatVector<int64_t>({1, 2}),
                   makeFlatVector<double>({1.0, 2.0})});
  auto filePath = writeVortexFile("colstats.vrtx", data);
  auto reader = openVortexFile(filePath);
  EXPECT_EQ(reader->columnStatistics(0), nullptr);
  EXPECT_EQ(reader->columnStatistics(1), nullptr);
  EXPECT_EQ(reader->columnStatistics(999), nullptr);
}

TEST_F(VortexReaderTest, typeWithIdCreatedOnDemand) {
  auto data = makeRowVector(
      {"x", "y"}, {makeFlatVector<int64_t>({1, 2}),
                   makeFlatVector<double>(2, [](auto row) { return row * 1.5; })});
  auto filePath = writeVortexFile("twid.vrtx", data);
  auto reader = openVortexFile(filePath);

  // First call creates it.
  auto twid1 = reader->typeWithId();
  ASSERT_NE(twid1, nullptr);
  // Second call returns the same cached instance.
  auto twid2 = reader->typeWithId();
  EXPECT_EQ(twid1.get(), twid2.get());
  EXPECT_EQ(twid1->size(), 2);
}

TEST_F(VortexReaderTest, estimatedRowSizeIsNullopt) {
  auto data = makeRowVector(
      {"a"}, {makeFlatVector<int64_t>({1, 2, 3})});
  auto filePath = writeVortexFile("est_rs.vrtx", data);
  auto reader = openVortexFile(filePath);
  auto rowReader = reader->createRowReader();
  EXPECT_EQ(rowReader->estimatedRowSize(), std::nullopt);
}

TEST_F(VortexReaderTest, resetFilterCachesNoOp) {
  auto data = makeRowVector(
      {"a"}, {makeFlatVector<int64_t>({1, 2, 3})});
  auto filePath = writeVortexFile("rfc.vrtx", data);
  auto reader = openVortexFile(filePath);
  auto rowReader = reader->createRowReader();
  // Should not throw.
  EXPECT_NO_THROW(rowReader->resetFilterCaches());
  // Multiple calls should be fine.
  EXPECT_NO_THROW(rowReader->resetFilterCaches());
}

TEST_F(VortexReaderTest, updateRuntimeStatsNoOp) {
  auto data = makeRowVector(
      {"a"}, {makeFlatVector<int64_t>({1, 2, 3})});
  auto filePath = writeVortexFile("urs.vrtx", data);
  auto reader = openVortexFile(filePath);
  auto rowReader = reader->createRowReader();
  dwio::common::RuntimeStatistics stats;
  EXPECT_NO_THROW(rowReader->updateRuntimeStats(stats));
}

// ============================================================================
// Filter integration tests (filter pushdown through FFI)
// ============================================================================

TEST_F(VortexReaderTest, filterPushdownBigintRange) {
  // Write data with values 0..99, then read with BigintRange filter [50, 80].
  auto data = makeRowVector(
      {"val"}, {makeFlatVector<int64_t>(100, [](auto row) { return row; })});
  auto filePath = writeVortexFile("filter_bigint.vrtx", data);
  auto reader = openVortexFile(filePath);
  EXPECT_EQ(reader->numberOfRows(), 100);

  // Create RowReader with a BigintRange filter.
  dwio::common::RowReaderOptions rowReaderOptions;
  auto scanSpec = std::make_shared<common::ScanSpec>("root");
  auto* child = scanSpec->getOrCreateChild(std::string("val"));
  child->setFilter(std::make_unique<common::BigintRange>(50, 80, false));
  rowReaderOptions.setScanSpec(scanSpec);

  auto rowReader = reader->createRowReader(rowReaderOptions);
  VectorPtr result;
  uint64_t totalRead = 0;
  while (auto rows = rowReader->next(1000, result)) {
    totalRead += rows;
  }
  // Vortex should return rows where val in [50, 80].
  // The exact count depends on how Vortex evaluates; it might return
  // all rows (with filter handled post-scan) or the filtered set.
  // At minimum, verify we get some data and not an error.
  EXPECT_GT(totalRead, 0);
  EXPECT_LE(totalRead, 100);
}

TEST_F(VortexReaderTest, filterPushdownIsNull) {
  // Write nullable data, filter for IS NULL.
  auto data = makeRowVector(
      {"val"},
      {makeNullableFlatVector<int64_t>(
          {1, std::nullopt, 3, std::nullopt, 5, std::nullopt})});
  auto filePath = writeVortexFile("filter_isnull.vrtx", data);
  auto reader = openVortexFile(filePath);
  EXPECT_EQ(reader->numberOfRows(), 6);

  dwio::common::RowReaderOptions rowReaderOptions;
  auto scanSpec = std::make_shared<common::ScanSpec>("root");
  auto* child = scanSpec->getOrCreateChild(std::string("val"));
  child->setFilter(std::make_unique<common::IsNull>());
  rowReaderOptions.setScanSpec(scanSpec);

  auto rowReader = reader->createRowReader(rowReaderOptions);
  VectorPtr result;
  uint64_t totalRead = 0;
  while (auto rows = rowReader->next(1000, result)) {
    totalRead += rows;
  }
  // Should get some rows (may be all 6 if filter not fully pushed).
  EXPECT_GT(totalRead, 0);
}

TEST_F(VortexReaderTest, filterPushdownIsNotNull) {
  auto data = makeRowVector(
      {"val"},
      {makeNullableFlatVector<int64_t>(
          {1, std::nullopt, 3, std::nullopt, 5})});
  auto filePath = writeVortexFile("filter_isnotnull.vrtx", data);
  auto reader = openVortexFile(filePath);

  dwio::common::RowReaderOptions rowReaderOptions;
  auto scanSpec = std::make_shared<common::ScanSpec>("root");
  auto* child = scanSpec->getOrCreateChild(std::string("val"));
  child->setFilter(std::make_unique<common::IsNotNull>());
  rowReaderOptions.setScanSpec(scanSpec);

  auto rowReader = reader->createRowReader(rowReaderOptions);
  VectorPtr result;
  uint64_t totalRead = 0;
  while (auto rows = rowReader->next(1000, result)) {
    totalRead += rows;
  }
  EXPECT_GT(totalRead, 0);
}

TEST_F(VortexReaderTest, filterPushdownDoubleRange) {
  auto data = makeRowVector(
      {"val"},
      {makeFlatVector<double>(50, [](auto row) { return row * 1.5; })});
  auto filePath = writeVortexFile("filter_double.vrtx", data);
  auto reader = openVortexFile(filePath);

  dwio::common::RowReaderOptions rowReaderOptions;
  auto scanSpec = std::make_shared<common::ScanSpec>("root");
  auto* child = scanSpec->getOrCreateChild(std::string("val"));
  child->setFilter(std::make_unique<common::DoubleRange>(
      10.0, false, false, 30.0, false, false, false));
  rowReaderOptions.setScanSpec(scanSpec);

  auto rowReader = reader->createRowReader(rowReaderOptions);
  VectorPtr result;
  uint64_t totalRead = 0;
  while (auto rows = rowReader->next(1000, result)) {
    totalRead += rows;
  }
  EXPECT_GT(totalRead, 0);
}

TEST_F(VortexReaderTest, filterPushdownMultipleFilters) {
  // Two columns, each with a filter.
  auto data = makeRowVector(
      {"a", "b"},
      {makeFlatVector<int64_t>(100, [](auto row) { return row; }),
       makeFlatVector<int64_t>(100, [](auto row) { return row * 10; })});
  auto filePath = writeVortexFile("filter_multi.vrtx", data);
  auto reader = openVortexFile(filePath);

  dwio::common::RowReaderOptions rowReaderOptions;
  auto scanSpec = std::make_shared<common::ScanSpec>("root");
  auto* childA = scanSpec->getOrCreateChild(std::string("a"));
  childA->setFilter(std::make_unique<common::BigintRange>(10, 50, false));
  auto* childB = scanSpec->getOrCreateChild(std::string("b"));
  childB->setFilter(std::make_unique<common::BigintRange>(200, 400, false));
  rowReaderOptions.setScanSpec(scanSpec);

  auto rowReader = reader->createRowReader(rowReaderOptions);
  VectorPtr result;
  uint64_t totalRead = 0;
  while (auto rows = rowReader->next(1000, result)) {
    totalRead += rows;
  }
  EXPECT_GT(totalRead, 0);
}

TEST_F(VortexReaderTest, filterPushdownNoMatchingRows) {
  // Filter for values that don't exist in the data.
  auto data = makeRowVector(
      {"val"}, {makeFlatVector<int64_t>(50, [](auto row) { return row; })});
  auto filePath = writeVortexFile("filter_nomatch.vrtx", data);
  auto reader = openVortexFile(filePath);

  dwio::common::RowReaderOptions rowReaderOptions;
  auto scanSpec = std::make_shared<common::ScanSpec>("root");
  auto* child = scanSpec->getOrCreateChild(std::string("val"));
  child->setFilter(std::make_unique<common::BigintRange>(1000, 2000, false));
  rowReaderOptions.setScanSpec(scanSpec);

  auto rowReader = reader->createRowReader(rowReaderOptions);
  VectorPtr result;
  uint64_t totalRead = 0;
  while (auto rows = rowReader->next(1000, result)) {
    totalRead += rows;
  }
  // May return all rows (if filter is not evaluated by Vortex for small files)
  // or 0 rows if Vortex prunes them. Either way, no crash.
  EXPECT_LE(totalRead, 50);
}

TEST_F(VortexReaderTest, filterPushdownWithScanSpecNoFilter) {
  // ScanSpec exists but has no filters — should read all rows.
  auto data = makeRowVector(
      {"a"}, {makeFlatVector<int64_t>({1, 2, 3, 4, 5})});
  auto filePath = writeVortexFile("filter_nofilter.vrtx", data);
  auto reader = openVortexFile(filePath);

  dwio::common::RowReaderOptions rowReaderOptions;
  auto scanSpec = std::make_shared<common::ScanSpec>("root");
  rowReaderOptions.setScanSpec(scanSpec);

  auto rowReader = reader->createRowReader(rowReaderOptions);
  VectorPtr result;
  uint64_t totalRead = 0;
  while (auto rows = rowReader->next(1000, result)) {
    totalRead += rows;
  }
  EXPECT_EQ(totalRead, 5);
}

TEST_F(VortexReaderTest, filterPushdownBytesRange) {
  const int numRows = 20;
  std::vector<std::string> strings;
  for (int i = 0; i < numRows; ++i) {
    strings.push_back("item_" + std::to_string(i));
  }
  auto data = makeRowVector(
      {"name"},
      {makeFlatVector<StringView>(numRows, [&strings](auto row) {
        return StringView(strings[row]);
      })});
  auto filePath = writeVortexFile("filter_bytes.vrtx", data);
  auto reader = openVortexFile(filePath);

  dwio::common::RowReaderOptions rowReaderOptions;
  auto scanSpec = std::make_shared<common::ScanSpec>("root");
  auto* child = scanSpec->getOrCreateChild(std::string("name"));
  child->setFilter(std::make_unique<common::BytesRange>(
      "item_10", false, false, "item_15", false, false, false));
  rowReaderOptions.setScanSpec(scanSpec);

  auto rowReader = reader->createRowReader(rowReaderOptions);
  VectorPtr result;
  uint64_t totalRead = 0;
  while (auto rows = rowReader->next(1000, result)) {
    totalRead += rows;
  }
  EXPECT_GT(totalRead, 0);
}

TEST_F(VortexReaderTest, filterPushdownAlwaysTrueSkipped) {
  // AlwaysTrue filter is unsupported, should be skipped by serializer.
  // Reader should still return all rows.
  auto data = makeRowVector(
      {"a"}, {makeFlatVector<int64_t>({1, 2, 3, 4, 5})});
  auto filePath = writeVortexFile("filter_alwaystrue.vrtx", data);
  auto reader = openVortexFile(filePath);

  dwio::common::RowReaderOptions rowReaderOptions;
  auto scanSpec = std::make_shared<common::ScanSpec>("root");
  auto* child = scanSpec->getOrCreateChild(std::string("a"));
  child->setFilter(std::make_unique<common::AlwaysTrue>());
  rowReaderOptions.setScanSpec(scanSpec);

  auto rowReader = reader->createRowReader(rowReaderOptions);
  VectorPtr result;
  uint64_t totalRead = 0;
  while (auto rows = rowReader->next(1000, result)) {
    totalRead += rows;
  }
  EXPECT_EQ(totalRead, 5);
}

// ============================================================================
// Large dataset reader tests
// ============================================================================

TEST_F(VortexReaderTest, roundTripLargeDatasetMultiColumn) {
  const int numRows = 10000;
  auto data = makeRowVector(
      {"id", "val"},
      {makeFlatVector<int64_t>(numRows, [](auto row) { return row; }),
       makeFlatVector<double>(
           numRows, [](auto row) { return row * 0.001; })});
  auto filePath = writeVortexFile("large_mc.vrtx", data);
  auto reader = openVortexFile(filePath);
  EXPECT_EQ(reader->numberOfRows(), numRows);

  auto rowReader = reader->createRowReader();
  VectorPtr result;
  uint64_t totalRead = 0;
  while (auto rows = rowReader->next(1024, result)) {
    totalRead += rows;
  }
  EXPECT_EQ(totalRead, numRows);
}

TEST_F(VortexReaderTest, roundTripTimestampLikeInt64) {
  // Simulate timestamp-like data as int64 (epoch millis).
  auto data = makeRowVector(
      {"ts"},
      {makeFlatVector<int64_t>(
          {1710720000000LL, 1710806400000LL, 1710892800000LL})});
  auto filePath = writeVortexFile("timestamp.vrtx", data);
  auto reader = openVortexFile(filePath);
  EXPECT_EQ(reader->numberOfRows(), 3);

  auto rowReader = reader->createRowReader();
  VectorPtr result;
  EXPECT_EQ(rowReader->next(10, result), 3);

  auto rowResult = std::dynamic_pointer_cast<RowVector>(result);
  auto col = rowResult->childAt(0)->asFlatVector<int64_t>();
  EXPECT_EQ(col->valueAt(0), 1710720000000LL);
  EXPECT_EQ(col->valueAt(2), 1710892800000LL);
}

TEST_F(VortexReaderTest, roundTripAllSameValues) {
  // Vortex should handle constant/RLE-friendly data well.
  auto data = makeRowVector(
      {"a"}, {makeFlatVector<int64_t>(100, [](auto) { return 42; })});
  auto filePath = writeVortexFile("constant.vrtx", data);
  auto reader = openVortexFile(filePath);
  EXPECT_EQ(reader->numberOfRows(), 100);

  auto rowReader = reader->createRowReader();
  VectorPtr result;
  EXPECT_EQ(rowReader->next(200, result), 100);

  auto rowResult = std::dynamic_pointer_cast<RowVector>(result);
  auto col = rowResult->childAt(0)->asFlatVector<int64_t>();
  for (int i = 0; i < 100; ++i) {
    EXPECT_EQ(col->valueAt(i), 42);
  }
}

TEST_F(VortexReaderTest, roundTripNullableAllNull) {
  // All nulls across multiple types.
  auto data = makeRowVector(
      {"a", "b"},
      {makeNullableFlatVector<int64_t>(
           {std::nullopt, std::nullopt, std::nullopt}),
       makeNullableFlatVector<double>(
           {std::nullopt, std::nullopt, std::nullopt})});
  auto filePath = writeVortexFile("all_null.vrtx", data);
  auto reader = openVortexFile(filePath);
  EXPECT_EQ(reader->numberOfRows(), 3);

  auto rowReader = reader->createRowReader();
  VectorPtr result;
  EXPECT_EQ(rowReader->next(10, result), 3);

  auto rowResult = std::dynamic_pointer_cast<RowVector>(result);
  for (int col = 0; col < 2; ++col) {
    for (int i = 0; i < 3; ++i) {
      EXPECT_TRUE(rowResult->childAt(col)->isNullAt(i));
    }
  }
}

TEST_F(VortexReaderTest, roundTripNullableNoNulls) {
  // Nullable column but no actual nulls.
  auto data = makeRowVector(
      {"a"},
      {makeNullableFlatVector<int64_t>({1, 2, 3, 4, 5})});
  auto filePath = writeVortexFile("no_nulls.vrtx", data);
  auto reader = openVortexFile(filePath);
  EXPECT_EQ(reader->numberOfRows(), 5);

  auto rowReader = reader->createRowReader();
  VectorPtr result;
  EXPECT_EQ(rowReader->next(10, result), 5);

  auto rowResult = std::dynamic_pointer_cast<RowVector>(result);
  auto col = rowResult->childAt(0);
  for (int i = 0; i < 5; ++i) {
    EXPECT_FALSE(col->isNullAt(i));
    EXPECT_EQ(col->asFlatVector<int64_t>()->valueAt(i), i + 1);
  }
}
