/*
 * Copyright (c) ByteDance Ltd. and/or its affiliates.
 * SPDX-License-Identifier: Apache-2.0
 */

#include "bolt/dwio/common/SelectionPushdown.h"
#include "bolt/common/base/BitUtil.h"
#include "bolt/common/base/Nulls.h"

#include <folly/Random.h>
#include <gtest/gtest.h>
#include <numeric>

using namespace bytedance::bolt;
using namespace bytedance::bolt::dwio::common;

class SelectionPushdownTest : public testing::Test {
 protected:
  void SetUp() override {
    rng_.seed(42);
  }

  // Pack values into bit-packed format like Parquet dictionary indices.
  // Returns packed data as uint64_t words.
  std::vector<uint64_t> packValues(
      const std::vector<uint32_t>& values,
      uint8_t bitWidth) {
    auto numBits = values.size() * bitWidth;
    auto numWords = (numBits + 63) / 64;
    std::vector<uint64_t> packed(numWords + 1, 0); // +1 for safe over-read
    for (size_t i = 0; i < values.size(); ++i) {
      bits::copyBits(
          reinterpret_cast<const uint64_t*>(&values[i]),
          0,
          packed.data(),
          i * bitWidth,
          bitWidth);
    }
    return packed;
  }

  // Produce a simple reference result: iterate values, check passBitmap,
  // collect passing rows and indices.
  void referenceFilter(
      const std::vector<uint32_t>& values,
      const std::vector<uint8_t>& passBitmap,
      int32_t firstRow,
      std::vector<int32_t>& refHits,
      std::vector<uint32_t>& refValues) {
    refHits.clear();
    refValues.clear();
    for (size_t i = 0; i < values.size(); ++i) {
      if (passBitmap[values[i]]) {
        refHits.push_back(firstRow + i);
        refValues.push_back(values[i]);
      }
    }
  }

  std::mt19937 rng_;
};

// --- CompactionMaskTables tests ---

TEST_F(SelectionPushdownTest, CompactionMaskTablesAllPass) {
  // All 8 bytes pass: every byte should be selected.
  auto mask = kCompactionMasks.byteCompact[0xFF];
  EXPECT_EQ(mask, ~0ULL);
}

TEST_F(SelectionPushdownTest, CompactionMaskTablesNonePass) {
  EXPECT_EQ(kCompactionMasks.byteCompact[0x00], 0ULL);
}

TEST_F(SelectionPushdownTest, CompactionMaskTablesFirstOnly) {
  // Only first byte passes: 0xFF in bits 0-7.
  auto mask = kCompactionMasks.byteCompact[0x01];
  EXPECT_EQ(mask, 0xFFULL);
}

// --- buildSelectionMask tests ---

TEST_F(SelectionPushdownTest, BuildSelectionMask8AllPass) {
  uint8_t passBitmap[256];
  memset(passBitmap, 1, sizeof(passBitmap));
  // 8 indices packed in a uint64_t (one per byte), all with passBitmap=1.
  uint64_t decoded = 0x0706050403020100ULL; // indices 0,1,2,3,4,5,6,7
  auto mask = buildSelectionMask8(decoded, passBitmap);
  EXPECT_EQ(mask, 0xFF);
}

TEST_F(SelectionPushdownTest, BuildSelectionMask8NonePass) {
  uint8_t passBitmap[256];
  memset(passBitmap, 0, sizeof(passBitmap));
  uint64_t decoded = 0x0706050403020100ULL;
  auto mask = buildSelectionMask8(decoded, passBitmap);
  EXPECT_EQ(mask, 0x00);
}

TEST_F(SelectionPushdownTest, BuildSelectionMask8Partial) {
  uint8_t passBitmap[256];
  memset(passBitmap, 0, sizeof(passBitmap));
  // Only even indices pass.
  passBitmap[0] = 1;
  passBitmap[2] = 1;
  passBitmap[4] = 1;
  passBitmap[6] = 1;
  uint64_t decoded = 0x0706050403020100ULL; // indices 0,1,2,3,4,5,6,7
  auto mask = buildSelectionMask8(decoded, passBitmap);
  // Bit 0 (idx=0): pass, bit 1 (idx=1): fail, bit 2 (idx=2): pass, ...
  EXPECT_EQ(mask, 0b01010101); // 0x55
}

TEST_F(SelectionPushdownTest, BuildSelectionMask4AllPass) {
  uint8_t passBitmap[256];
  memset(passBitmap, 1, sizeof(passBitmap));
  uint16_t indices[4] = {0, 100, 200, 255};
  auto mask = buildSelectionMask4(indices, passBitmap);
  EXPECT_EQ(mask, 0xF);
}

TEST_F(SelectionPushdownTest, BuildSelectionMask4NonePass) {
  uint8_t passBitmap[256];
  memset(passBitmap, 0, sizeof(passBitmap));
  uint16_t indices[4] = {0, 100, 200, 255};
  auto mask = buildSelectionMask4(indices, passBitmap);
  EXPECT_EQ(mask, 0x0);
}

// --- selectiveScanDense tests ---

TEST_F(SelectionPushdownTest, DenseScanAllPassWidth4) {
  const int numValues = 32;
  const uint8_t bitWidth = 4;
  const int dictSize = 16; // 4-bit => max 16 entries

  // Create values: all indices from 0 to 15, repeating.
  std::vector<uint32_t> values(numValues);
  for (int i = 0; i < numValues; ++i) {
    values[i] = i % dictSize;
  }

  // All pass.
  std::vector<uint8_t> passBitmap(dictSize, 1);

  auto packed = packValues(values, bitWidth);

  std::vector<int32_t> filterHits(numValues);
  std::vector<uint32_t> outValues(numValues);
  int32_t numOutput = 0;

  selectiveScanDense<false, uint32_t>(
      packed.data(),
      0, // bitOffset
      bitWidth,
      passBitmap.data(),
      0, // firstRow
      numValues,
      nullptr, // scatterRows
      filterHits.data(),
      outValues.data(),
      numOutput);

  // All should pass.
  ASSERT_EQ(numOutput, numValues);
  for (int i = 0; i < numValues; ++i) {
    EXPECT_EQ(filterHits[i], i);
    EXPECT_EQ(outValues[i], values[i]);
  }
}

TEST_F(SelectionPushdownTest, DenseScanNonePassWidth4) {
  const int numValues = 32;
  const uint8_t bitWidth = 4;
  const int dictSize = 16;

  std::vector<uint32_t> values(numValues);
  for (int i = 0; i < numValues; ++i) {
    values[i] = i % dictSize;
  }

  // None pass.
  std::vector<uint8_t> passBitmap(dictSize, 0);

  auto packed = packValues(values, bitWidth);

  std::vector<int32_t> filterHits(numValues);
  std::vector<uint32_t> outValues(numValues);
  int32_t numOutput = 0;

  selectiveScanDense<false, uint32_t>(
      packed.data(),
      0,
      bitWidth,
      passBitmap.data(),
      0,
      numValues,
      nullptr,
      filterHits.data(),
      outValues.data(),
      numOutput);

  EXPECT_EQ(numOutput, 0);
}

TEST_F(SelectionPushdownTest, DenseScanPartialPassWidth4) {
  const int numValues = 32;
  const uint8_t bitWidth = 4;
  const int dictSize = 16;

  std::vector<uint32_t> values(numValues);
  for (int i = 0; i < numValues; ++i) {
    values[i] = i % dictSize;
  }

  // Only indices 0, 1, 2 pass (out of 16).
  std::vector<uint8_t> passBitmap(dictSize, 0);
  passBitmap[0] = 1;
  passBitmap[1] = 1;
  passBitmap[2] = 1;

  auto packed = packValues(values, bitWidth);

  std::vector<int32_t> filterHits(numValues);
  std::vector<uint32_t> outValues(numValues);
  int32_t numOutput = 0;

  selectiveScanDense<false, uint32_t>(
      packed.data(),
      0,
      bitWidth,
      passBitmap.data(),
      0,
      numValues,
      nullptr,
      filterHits.data(),
      outValues.data(),
      numOutput);

  // Reference
  std::vector<int32_t> refHits;
  std::vector<uint32_t> refValues;
  referenceFilter(values, passBitmap, 0, refHits, refValues);

  ASSERT_EQ(numOutput, static_cast<int32_t>(refHits.size()));
  for (int i = 0; i < numOutput; ++i) {
    EXPECT_EQ(filterHits[i], refHits[i]) << "at index " << i;
    EXPECT_EQ(outValues[i], refValues[i]) << "at index " << i;
  }
}

TEST_F(SelectionPushdownTest, DenseScanWithBitOffsetWidth4) {
  const int numValues = 16;
  const uint8_t bitWidth = 4;
  const int dictSize = 16;

  std::vector<uint32_t> values(numValues);
  for (int i = 0; i < numValues; ++i) {
    values[i] = i % dictSize;
  }

  // Pack with a 4-bit offset (skip 1 value worth of bits).
  std::vector<uint32_t> paddedValues;
  paddedValues.push_back(0); // padding value
  paddedValues.insert(paddedValues.end(), values.begin(), values.end());
  auto packed = packValues(paddedValues, bitWidth);

  // All pass.
  std::vector<uint8_t> passBitmap(dictSize, 1);

  std::vector<int32_t> filterHits(numValues);
  std::vector<uint32_t> outValues(numValues);
  int32_t numOutput = 0;

  selectiveScanDense<false, uint32_t>(
      packed.data(),
      4, // bitOffset: skip the padding value
      bitWidth,
      passBitmap.data(),
      100, // firstRow
      numValues,
      nullptr,
      filterHits.data(),
      outValues.data(),
      numOutput);

  ASSERT_EQ(numOutput, numValues);
  for (int i = 0; i < numValues; ++i) {
    EXPECT_EQ(filterHits[i], 100 + i);
    EXPECT_EQ(outValues[i], values[i]);
  }
}

TEST_F(SelectionPushdownTest, DenseScanWidth1) {
  const int numValues = 24;
  const uint8_t bitWidth = 1;
  const int dictSize = 2;

  // All values are 0 or 1.
  std::vector<uint32_t> values(numValues);
  for (int i = 0; i < numValues; ++i) {
    values[i] = i % 2;
  }

  // Only value 1 passes.
  std::vector<uint8_t> passBitmap = {0, 1};

  auto packed = packValues(values, bitWidth);

  std::vector<int32_t> filterHits(numValues);
  std::vector<uint32_t> outValues(numValues);
  int32_t numOutput = 0;

  selectiveScanDense<false, uint32_t>(
      packed.data(),
      0,
      bitWidth,
      passBitmap.data(),
      0,
      numValues,
      nullptr,
      filterHits.data(),
      outValues.data(),
      numOutput);

  std::vector<int32_t> refHits;
  std::vector<uint32_t> refValues;
  referenceFilter(values, passBitmap, 0, refHits, refValues);

  ASSERT_EQ(numOutput, static_cast<int32_t>(refHits.size()));
  for (int i = 0; i < numOutput; ++i) {
    EXPECT_EQ(filterHits[i], refHits[i]);
    EXPECT_EQ(outValues[i], refValues[i]);
  }
}

TEST_F(SelectionPushdownTest, DenseScanWidth8) {
  const int numValues = 40;
  const uint8_t bitWidth = 8;
  const int dictSize = 256;

  std::vector<uint32_t> values(numValues);
  for (int i = 0; i < numValues; ++i) {
    values[i] = folly::Random::rand32(rng_) % dictSize;
  }

  // 50% selectivity: even indices pass.
  std::vector<uint8_t> passBitmap(dictSize, 0);
  for (int i = 0; i < dictSize; i += 2) {
    passBitmap[i] = 1;
  }

  auto packed = packValues(values, bitWidth);

  std::vector<int32_t> filterHits(numValues);
  std::vector<uint32_t> outValues(numValues);
  int32_t numOutput = 0;

  selectiveScanDense<false, uint32_t>(
      packed.data(),
      0,
      bitWidth,
      passBitmap.data(),
      0,
      numValues,
      nullptr,
      filterHits.data(),
      outValues.data(),
      numOutput);

  std::vector<int32_t> refHits;
  std::vector<uint32_t> refValues;
  referenceFilter(values, passBitmap, 0, refHits, refValues);

  ASSERT_EQ(numOutput, static_cast<int32_t>(refHits.size()));
  for (int i = 0; i < numOutput; ++i) {
    EXPECT_EQ(filterHits[i], refHits[i]);
    EXPECT_EQ(outValues[i], refValues[i]);
  }
}

TEST_F(SelectionPushdownTest, DenseScanWidth12) {
  const int numValues = 20;
  const uint8_t bitWidth = 12;
  const int dictSize = 4096;

  std::vector<uint32_t> values(numValues);
  for (int i = 0; i < numValues; ++i) {
    values[i] = folly::Random::rand32(rng_) % dictSize;
  }

  // 10% selectivity.
  std::vector<uint8_t> passBitmap(dictSize, 0);
  for (int i = 0; i < dictSize; i += 10) {
    passBitmap[i] = 1;
  }

  auto packed = packValues(values, bitWidth);

  std::vector<int32_t> filterHits(numValues);
  std::vector<uint32_t> outValues(numValues);
  int32_t numOutput = 0;

  selectiveScanDense<false, uint32_t>(
      packed.data(),
      0,
      bitWidth,
      passBitmap.data(),
      0,
      numValues,
      nullptr,
      filterHits.data(),
      outValues.data(),
      numOutput);

  std::vector<int32_t> refHits;
  std::vector<uint32_t> refValues;
  referenceFilter(values, passBitmap, 0, refHits, refValues);

  ASSERT_EQ(numOutput, static_cast<int32_t>(refHits.size()));
  for (int i = 0; i < numOutput; ++i) {
    EXPECT_EQ(filterHits[i], refHits[i]);
    EXPECT_EQ(outValues[i], refValues[i]);
  }
}

TEST_F(SelectionPushdownTest, DenseScanFilterOnlyWidth4) {
  const int numValues = 32;
  const uint8_t bitWidth = 4;
  const int dictSize = 16;

  std::vector<uint32_t> values(numValues);
  for (int i = 0; i < numValues; ++i) {
    values[i] = i % dictSize;
  }

  std::vector<uint8_t> passBitmap(dictSize, 0);
  passBitmap[0] = 1;
  passBitmap[5] = 1;

  auto packed = packValues(values, bitWidth);

  std::vector<int32_t> filterHits(numValues);
  std::vector<uint32_t> outValues(numValues, 0xDEAD); // should not be touched
  int32_t numOutput = 0;

  // filterOnly = true: don't write values.
  selectiveScanDense<true, uint32_t>(
      packed.data(),
      0,
      bitWidth,
      passBitmap.data(),
      0,
      numValues,
      nullptr,
      filterHits.data(),
      outValues.data(),
      numOutput);

  std::vector<int32_t> refHits;
  std::vector<uint32_t> refValues;
  referenceFilter(values, passBitmap, 0, refHits, refValues);

  ASSERT_EQ(numOutput, static_cast<int32_t>(refHits.size()));
  for (int i = 0; i < numOutput; ++i) {
    EXPECT_EQ(filterHits[i], refHits[i]);
  }
}

TEST_F(SelectionPushdownTest, DenseScanWithScatterRows) {
  const int numValues = 16;
  const uint8_t bitWidth = 4;
  const int dictSize = 16;

  std::vector<uint32_t> values(numValues);
  for (int i = 0; i < numValues; ++i) {
    values[i] = i % dictSize;
  }

  // ScatterRows: every other position.
  std::vector<int32_t> scatterRows(numValues);
  for (int i = 0; i < numValues; ++i) {
    scatterRows[i] = i * 2;
  }

  std::vector<uint8_t> passBitmap(dictSize, 1); // all pass

  auto packed = packValues(values, bitWidth);

  std::vector<int32_t> filterHits(numValues);
  std::vector<uint32_t> outValues(numValues);
  int32_t numOutput = 0;

  selectiveScanDense<false, uint32_t>(
      packed.data(),
      0,
      bitWidth,
      passBitmap.data(),
      0,
      numValues,
      scatterRows.data(),
      filterHits.data(),
      outValues.data(),
      numOutput);

  ASSERT_EQ(numOutput, numValues);
  for (int i = 0; i < numValues; ++i) {
    EXPECT_EQ(filterHits[i], scatterRows[i]);
    EXPECT_EQ(outValues[i], values[i]);
  }
}

// --- selectiveScanSparse tests ---

TEST_F(SelectionPushdownTest, SparseScanAllPass) {
  const int numValues = 100;
  const uint8_t bitWidth = 6;
  const int dictSize = 64;

  std::vector<uint32_t> allValues(numValues);
  for (int i = 0; i < numValues; ++i) {
    allValues[i] = folly::Random::rand32(rng_) % dictSize;
  }

  // Select sparse rows: {0, 3, 7, 12, 50, 99}.
  std::vector<int32_t> rows = {0, 3, 7, 12, 50, 99};
  int32_t numRows = rows.size();

  std::vector<uint8_t> passBitmap(dictSize, 1); // all pass

  auto packed = packValues(allValues, bitWidth);

  std::vector<int32_t> filterHits(numRows);
  std::vector<uint32_t> outValues(numRows);
  int32_t numOutput = 0;

  selectiveScanSparse<false, uint32_t>(
      packed.data(),
      0,
      bitWidth,
      passBitmap.data(),
      rows.data(),
      numRows,
      0, // rowBias
      nullptr,
      filterHits.data(),
      outValues.data(),
      numOutput);

  ASSERT_EQ(numOutput, numRows);
  for (int i = 0; i < numRows; ++i) {
    EXPECT_EQ(filterHits[i], rows[i]);
    EXPECT_EQ(outValues[i], allValues[rows[i]]);
  }
}

TEST_F(SelectionPushdownTest, SparseScanPartialPass) {
  const int numValues = 100;
  const uint8_t bitWidth = 4;
  const int dictSize = 16;

  std::vector<uint32_t> allValues(numValues);
  for (int i = 0; i < numValues; ++i) {
    allValues[i] = i % dictSize;
  }

  std::vector<int32_t> rows = {0, 1, 2, 3, 10, 20, 30, 50, 80, 99};
  int32_t numRows = rows.size();

  // Only index 0 passes.
  std::vector<uint8_t> passBitmap(dictSize, 0);
  passBitmap[0] = 1;

  auto packed = packValues(allValues, bitWidth);

  std::vector<int32_t> filterHits(numRows);
  std::vector<uint32_t> outValues(numRows);
  int32_t numOutput = 0;

  selectiveScanSparse<false, uint32_t>(
      packed.data(),
      0,
      bitWidth,
      passBitmap.data(),
      rows.data(),
      numRows,
      0,
      nullptr,
      filterHits.data(),
      outValues.data(),
      numOutput);

  // Manually check which rows have value 0.
  int expectedOutput = 0;
  for (int i = 0; i < numRows; ++i) {
    if (allValues[rows[i]] == 0) {
      EXPECT_EQ(filterHits[expectedOutput], rows[i]);
      EXPECT_EQ(outValues[expectedOutput], 0u);
      ++expectedOutput;
    }
  }
  EXPECT_EQ(numOutput, expectedOutput);
}

// --- canUseSelectionPushdown tests ---

TEST_F(SelectionPushdownTest, CanUseSelectionPushdown) {
  uint8_t bitmap[1] = {1};

  // All conditions met.
  EXPECT_TRUE(canUseSelectionPushdown(true, bitmap, 8));

  // filterCacheComplete is false.
  EXPECT_FALSE(canUseSelectionPushdown(false, bitmap, 8));

  // passBitmap is null.
  EXPECT_FALSE(canUseSelectionPushdown(true, nullptr, 8));

  // bitWidth > 16.
  EXPECT_FALSE(canUseSelectionPushdown(true, bitmap, 17));

  // bitWidth exactly 16 should be allowed.
  EXPECT_TRUE(canUseSelectionPushdown(true, bitmap, 16));
}

// --- Large random test: compare PEXT path against reference ---

TEST_F(SelectionPushdownTest, LargeRandomDenseScan) {
  for (uint8_t bitWidth : {1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 12, 14, 16}) {
    const int numValues = 1000;
    const int dictSize = 1 << std::min<int>(bitWidth, 16);

    std::vector<uint32_t> values(numValues);
    for (int i = 0; i < numValues; ++i) {
      values[i] = folly::Random::rand32(rng_) % dictSize;
    }

    // Random selectivity.
    std::vector<uint8_t> passBitmap(dictSize);
    for (int i = 0; i < dictSize; ++i) {
      passBitmap[i] = (folly::Random::rand32(rng_) % 4 == 0) ? 1 : 0;
    }

    auto packed = packValues(values, bitWidth);

    std::vector<int32_t> filterHits(numValues);
    std::vector<uint32_t> outValues(numValues);
    int32_t numOutput = 0;

    selectiveScanDense<false, uint32_t>(
        packed.data(),
        0,
        bitWidth,
        passBitmap.data(),
        0,
        numValues,
        nullptr,
        filterHits.data(),
        outValues.data(),
        numOutput);

    // Reference.
    std::vector<int32_t> refHits;
    std::vector<uint32_t> refValues;
    referenceFilter(values, passBitmap, 0, refHits, refValues);

    ASSERT_EQ(numOutput, static_cast<int32_t>(refHits.size()))
        << "bitWidth=" << static_cast<int>(bitWidth);
    for (int i = 0; i < numOutput; ++i) {
      EXPECT_EQ(filterHits[i], refHits[i])
          << "bitWidth=" << static_cast<int>(bitWidth) << " i=" << i;
      EXPECT_EQ(outValues[i], refValues[i])
          << "bitWidth=" << static_cast<int>(bitWidth) << " i=" << i;
    }
  }
}

TEST_F(SelectionPushdownTest, LargeRandomDenseScanWithBitOffset) {
  for (uint8_t bitWidth : {4, 8, 12}) {
    for (int32_t bitOffset : {0, 1, 3, 7}) {
      const int numValues = 500;
      const int dictSize = 1 << std::min<int>(bitWidth, 16);

      std::vector<uint32_t> values(numValues);
      for (int i = 0; i < numValues; ++i) {
        values[i] = folly::Random::rand32(rng_) % dictSize;
      }

      std::vector<uint8_t> passBitmap(dictSize);
      for (int i = 0; i < dictSize; ++i) {
        passBitmap[i] = (folly::Random::rand32(rng_) % 2 == 0) ? 1 : 0;
      }

      // Pack with offset: prepend extra bits.
      int paddingValues = (bitOffset + bitWidth - 1) / bitWidth;
      if (paddingValues == 0 && bitOffset > 0) {
        paddingValues = 1;
      }
      std::vector<uint32_t> paddedValues(paddingValues, 0);
      paddedValues.insert(paddedValues.end(), values.begin(), values.end());
      auto packed = packValues(paddedValues, bitWidth);
      int32_t actualOffset = paddingValues * bitWidth;

      std::vector<int32_t> filterHits(numValues);
      std::vector<uint32_t> outValues(numValues);
      int32_t numOutput = 0;

      selectiveScanDense<false, uint32_t>(
          packed.data(),
          actualOffset,
          bitWidth,
          passBitmap.data(),
          0,
          numValues,
          nullptr,
          filterHits.data(),
          outValues.data(),
          numOutput);

      std::vector<int32_t> refHits;
      std::vector<uint32_t> refValues;
      referenceFilter(values, passBitmap, 0, refHits, refValues);

      ASSERT_EQ(numOutput, static_cast<int32_t>(refHits.size()))
          << "bitWidth=" << static_cast<int>(bitWidth)
          << " offset=" << actualOffset;
      for (int i = 0; i < numOutput; ++i) {
        EXPECT_EQ(filterHits[i], refHits[i])
            << "bitWidth=" << static_cast<int>(bitWidth)
            << " offset=" << actualOffset << " i=" << i;
        EXPECT_EQ(outValues[i], refValues[i])
            << "bitWidth=" << static_cast<int>(bitWidth)
            << " offset=" << actualOffset << " i=" << i;
      }
    }
  }
}

// Test with non-multiple-of-8 number of values (tail handling).
TEST_F(SelectionPushdownTest, DenseScanNonAlignedCount) {
  for (int numValues : {1, 3, 7, 9, 13, 15, 17}) {
    const uint8_t bitWidth = 4;
    const int dictSize = 16;

    std::vector<uint32_t> values(numValues);
    for (int i = 0; i < numValues; ++i) {
      values[i] = folly::Random::rand32(rng_) % dictSize;
    }

    std::vector<uint8_t> passBitmap(dictSize, 0);
    passBitmap[0] = 1;
    passBitmap[3] = 1;
    passBitmap[7] = 1;

    auto packed = packValues(values, bitWidth);

    std::vector<int32_t> filterHits(numValues);
    std::vector<uint32_t> outValues(numValues);
    int32_t numOutput = 0;

    selectiveScanDense<false, uint32_t>(
        packed.data(),
        0,
        bitWidth,
        passBitmap.data(),
        0,
        numValues,
        nullptr,
        filterHits.data(),
        outValues.data(),
        numOutput);

    std::vector<int32_t> refHits;
    std::vector<uint32_t> refValues;
    referenceFilter(values, passBitmap, 0, refHits, refValues);

    ASSERT_EQ(numOutput, static_cast<int32_t>(refHits.size()))
        << "numValues=" << numValues;
    for (int i = 0; i < numOutput; ++i) {
      EXPECT_EQ(filterHits[i], refHits[i]) << "numValues=" << numValues;
      EXPECT_EQ(outValues[i], refValues[i]) << "numValues=" << numValues;
    }
  }
}
