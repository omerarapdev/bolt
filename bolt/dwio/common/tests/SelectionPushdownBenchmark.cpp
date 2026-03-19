/*
 * Copyright (c) ByteDance Ltd. and/or its affiliates.
 * SPDX-License-Identifier: Apache-2.0
 */

/// Microbenchmark for PEXT-based selection pushdown primitives.
///
/// Compares the performance of:
/// 1. Baseline: unpack ALL bit-packed values then filter (current approach)
/// 2. Selection pushdown: selective extraction using passBitmap
///
/// Run with: ./bolt_dwio_common_selection_pushdown_benchmark --bm_min_iters=5
///
/// NOTE: On ARM (Apple Silicon), only the scalar fallback is benchmarked.
/// The actual PEXT intrinsic path requires x86-64 with BMI2 (Haswell+/Zen3+).

#include "bolt/common/base/BitUtil.h"
#include "bolt/dwio/common/SelectionPushdown.h"

#include <folly/Benchmark.h>
#include <folly/Random.h>
#include <folly/init/Init.h>

using namespace bytedance::bolt;
using namespace bytedance::bolt::dwio::common;

// Number of values to process per benchmark iteration.
static constexpr int32_t kNumValues = 1024 * 64;

// Packed data buffer (large enough for 16-bit values).
static std::vector<uint64_t> packedData;
// Pass bitmap for the dictionary.
static std::vector<uint8_t> passBitmap;
// Output arrays.
static std::vector<int32_t> filterHits;
static std::vector<uint32_t> outputValues;
// Unpacked buffer for baseline.
static std::vector<uint32_t> unpackedBuffer;

// Current benchmark config.
static uint8_t currentBitWidth = 8;

/// Pack random values into bit-packed format for a given bitWidth.
static void packValues(
    uint8_t bitWidth,
    int32_t numValues,
    uint32_t dictSize) {
  // Allocate enough for numValues at bitWidth bits each, plus padding.
  auto numBits = static_cast<int64_t>(numValues) * bitWidth + 128;
  auto numWords = (numBits + 63) / 64;
  packedData.assign(numWords + 8, 0);

  // Pack random dictionary indices.
  auto* data = reinterpret_cast<char*>(packedData.data());
  for (int32_t i = 0; i < numValues; ++i) {
    uint32_t val = folly::Random::rand32() % dictSize;
    int64_t bitPos = static_cast<int64_t>(i) * bitWidth;
    int32_t bytePos = bitPos / 8;
    int32_t bitOff = bitPos % 8;
    uint64_t word = *reinterpret_cast<uint64_t*>(data + bytePos);
    word &= ~(static_cast<uint64_t>(bits::lowMask(bitWidth)) << bitOff);
    word |= static_cast<uint64_t>(val) << bitOff;
    *reinterpret_cast<uint64_t*>(data + bytePos) = word;
  }
}

/// Build passBitmap with a given selectivity (fraction of dict entries that
/// pass).
static void buildPassBitmap(uint32_t dictSize, double selectivity) {
  passBitmap.resize(dictSize);
  uint32_t numPass =
      std::max(1u, static_cast<uint32_t>(dictSize * selectivity));
  for (uint32_t i = 0; i < dictSize; ++i) {
    passBitmap[i] = (i < numPass) ? 1 : 0;
  }
  // Shuffle to randomize which entries pass.
  for (uint32_t i = dictSize - 1; i > 0; --i) {
    uint32_t j = folly::Random::rand32() % (i + 1);
    std::swap(passBitmap[i], passBitmap[j]);
  }
}

/// Baseline: unpack all values individually then filter.
/// Simulates the current decode-all → filter approach.
static void baselineUnpackAndFilter(int32_t numValues) {
  int32_t numOutput = 0;
  auto bitWidth = currentBitWidth;
  const uint64_t valueMask = bits::lowMask(bitWidth);
  auto* data = reinterpret_cast<const char*>(packedData.data());

  // Step 1: Unpack all values (scalar, equivalent to existing PDEP path).
  for (int32_t i = 0; i < numValues; ++i) {
    int64_t bitPos = static_cast<int64_t>(i) * bitWidth;
    int32_t bytePos = bitPos / 8;
    int32_t bitOff = bitPos % 8;
    uint64_t word = *reinterpret_cast<const uint64_t*>(data + bytePos);
    unpackedBuffer[i] = static_cast<uint32_t>((word >> bitOff) & valueMask);
  }

  // Step 2: Filter using passBitmap and compact output.
  for (int32_t i = 0; i < numValues; ++i) {
    uint32_t idx = unpackedBuffer[i];
    if (passBitmap[idx]) {
      filterHits[numOutput] = i;
      outputValues[numOutput] = idx;
      ++numOutput;
    }
  }
  folly::doNotOptimizeAway(numOutput);
}

/// Selection pushdown: selective extraction with passBitmap.
static void selectionPushdownScan(int32_t numValues) {
  int32_t numOutput = 0;
  selectiveScanDense<false /*filterOnly*/, uint32_t>(
      packedData.data(),
      0 /*bitOffset*/,
      currentBitWidth,
      passBitmap.data(),
      0 /*firstRow*/,
      numValues,
      nullptr /*scatterRows*/,
      filterHits.data(),
      outputValues.data(),
      numOutput);
  folly::doNotOptimizeAway(numOutput);
}

// ============================================================================
// Benchmarks
// All benchmarks use the same pre-configured data (bitWidth=8, sel=10%).
// The naming indicates what the benchmark is testing conceptually.
// ============================================================================

BENCHMARK(baseline_decode_all_then_filter) {
  baselineUnpackAndFilter(kNumValues);
}
BENCHMARK_RELATIVE(pushdown_selective_extract) {
  selectionPushdownScan(kNumValues);
}

BENCHMARK_DRAW_LINE();

// Smaller data size to measure per-value overhead.
BENCHMARK(baseline_4k_values) {
  baselineUnpackAndFilter(4096);
}
BENCHMARK_RELATIVE(pushdown_4k_values) {
  selectionPushdownScan(4096);
}

BENCHMARK_DRAW_LINE();

// Large data size.
BENCHMARK(baseline_256k_values) {
  baselineUnpackAndFilter(kNumValues * 4);
}
BENCHMARK_RELATIVE(pushdown_256k_values) {
  selectionPushdownScan(kNumValues * 4);
}

// ============================================================================

int main(int argc, char** argv) {
  folly::Init init(&argc, &argv);

  // Pre-allocate output buffers.
  filterHits.resize(kNumValues * 4);
  outputValues.resize(kNumValues * 4);
  unpackedBuffer.resize(kNumValues * 4);

  // Setup: bitWidth=8, dictSize=256, selectivity=10%
  currentBitWidth = 8;
  packValues(8, kNumValues * 4, 256);
  buildPassBitmap(256, 0.10);

  LOG(INFO) << "Selection Pushdown Microbenchmark";
  LOG(INFO) << "  Platform: "
#ifdef __BMI2__
            << "x86 with BMI2 (PEXT intrinsics active)";
#elif defined(__aarch64__)
            << "ARM64 (scalar fallback)";
#else
            << "Unknown (scalar fallback)";
#endif
  LOG(INFO) << "  Values per iteration: " << kNumValues
            << " (64K default, 4K small, 256K large)";
  LOG(INFO) << "  Data: bitWidth=8, dictSize=256, selectivity=10%";

  folly::runBenchmarks();
  return 0;
}
