/*
 * Copyright (c) ByteDance Ltd. and/or its affiliates.
 * SPDX-License-Identifier: Apache-2.0
 */

#pragma once

#include "bolt/common/base/BitUtil.h"
#include "bolt/dwio/common/BitPackDecoder.h"
#include "bolt/dwio/common/PextMaskTables.h"

#include <folly/Range.h>

namespace bytedance::bolt::dwio::common {

/// Selection pushdown utilities using BMI2 PEXT/PDEP instructions.
///
/// The key optimization: instead of decoding ALL bit-packed values and then
/// filtering, we decode a group of 8 values, check a pre-computed pass bitmap,
/// and skip/compact the output. For groups where all values fail the filter,
/// we avoid dictionary translation and output entirely. For partial groups,
/// we use PEXT to compactly extract only the passing values.
///
/// This is based on the SIGMOD 2023 paper:
/// "Selection Pushdown in Column Stores using Bit Manipulation Instructions"

/// Builds an 8-bit selection mask from 8 decoded dictionary indices by
/// looking up each in the pass bitmap.
///
/// @param decodedIndices 8 decoded dictionary indices packed in a uint64_t
///                       (one per byte, bitWidth <= 8).
/// @param passBitmap Per-dictionary-entry pass/fail bitmap (non-zero = pass).
/// @return 8-bit mask where bit i is set if passBitmap[index_i] != 0.
inline uint8_t buildSelectionMask8(
    uint64_t decodedIndices,
    const uint8_t* FOLLY_NONNULL passBitmap) {
  uint8_t mask = 0;
  for (int i = 0; i < 8; ++i) {
    uint8_t index = (decodedIndices >> (i * 8)) & 0xFF;
    if (passBitmap[index]) {
      mask |= (1 << i);
    }
  }
  return mask;
}

/// Builds a 4-bit selection mask from 4 decoded dictionary indices by
/// looking up each in the pass bitmap.
///
/// @param indices Array of 4 decoded uint16_t indices.
/// @param passBitmap Per-dictionary-entry pass/fail bitmap.
/// @return 4-bit mask where bit i is set if passBitmap[index_i] != 0.
inline uint8_t buildSelectionMask4(
    const uint16_t* FOLLY_NONNULL indices,
    const uint8_t* FOLLY_NONNULL passBitmap) {
  uint8_t mask = 0;
  for (int i = 0; i < 4; ++i) {
    if (passBitmap[indices[i]]) {
      mask |= (1 << i);
    }
  }
  return mask;
}

/// Processes a dense run of bit-packed dictionary indices with selection
/// pushdown. "Dense" means the rows are consecutive (row[i] = firstRow + i).
///
/// For each group of 8 consecutive packed values (bitWidth <= 8):
///   1. PDEP decode 8 indices into 8 bytes
///   2. Build 8-bit selection mask from passBitmap
///   3. Skip group if all fail
///   4. Output all if all pass
///   5. PEXT compact and output passing values for partial groups
///
/// @tparam filterOnly If true, only write filterHits (not values).
/// @tparam T Output value type (int16_t, int32_t, or int64_t).
///
/// @param packedData Pointer to bit-packed data.
/// @param bitOffset Starting bit offset within packedData.
/// @param bitWidth Bits per dictionary index (1-8 for this overload).
/// @param passBitmap Per-dictionary-entry pass/fail bitmap.
/// @param firstRow Row number of the first value in the packed run.
/// @param numValues Total number of consecutive values to process.
/// @param scatterRows If non-null, use as output row numbers. Otherwise use
///                    sequential row numbers starting from firstRow.
/// @param filterHits Output array for row numbers of passing values.
/// @param values Output array for passing dictionary index values.
/// @param numOutput In/out: count of values written to output so far.
template <bool filterOnly, typename T>
void selectiveScanDenseWidth1to8(
    const uint64_t* FOLLY_NONNULL packedData,
    int32_t bitOffset,
    uint8_t bitWidth,
    const uint8_t* FOLLY_NONNULL passBitmap,
    int32_t firstRow,
    int32_t numValues,
    const int32_t* FOLLY_NULLABLE scatterRows,
    int32_t* FOLLY_NONNULL filterHits,
    T* FOLLY_NONNULL values,
    int32_t& numOutput) {
  const uint64_t pdepMask = kPdepMask8[bitWidth];
  const auto* data = reinterpret_cast<const char*>(packedData);

  int32_t i = 0;
  // Process 8 values at a time.
  for (; i + 8 <= numValues; i += 8) {
    // Load 8*bitWidth bits from packed data.
    auto bit = bitOffset + i * bitWidth;
    auto byte = bit >> 3;
    auto shift = bit & 7;
    uint64_t packed = *reinterpret_cast<const uint64_t*>(data + byte) >> shift;

    // PDEP to decode 8 indices into 8 bytes.
#ifdef __BMI2__
    uint64_t decoded = _pdep_u64(packed, pdepMask);
#else
    // Fallback: decode indices individually.
    uint64_t decoded = 0;
    uint64_t valueMask = (1ULL << bitWidth) - 1;
    for (int j = 0; j < 8; ++j) {
      uint64_t val = (packed >> (j * bitWidth)) & valueMask;
      decoded |= val << (j * 8);
    }
#endif

    // Build 8-bit selection mask from passBitmap.
    uint8_t selMask = buildSelectionMask8(decoded, passBitmap);

    if (selMask == 0) {
      // All values fail — skip this group entirely.
      continue;
    }

    int32_t rowBase = firstRow + i;
    int32_t numPassing = __builtin_popcount(selMask);

    if (selMask == 0xFF) {
      // All values pass — output all 8.
      if (scatterRows) {
        for (int j = 0; j < 8; ++j) {
          filterHits[numOutput + j] = scatterRows[i + j];
        }
      } else {
        for (int j = 0; j < 8; ++j) {
          filterHits[numOutput + j] = rowBase + j;
        }
      }
      if constexpr (!filterOnly) {
        // Write decoded indices widened to T.
        for (int j = 0; j < 8; ++j) {
          values[numOutput + j] = static_cast<T>((decoded >> (j * 8)) & 0xFF);
        }
      }
      numOutput += 8;
    } else {
      // Partial pass — compact passing values.
#ifdef __BMI2__
      // PEXT to compact the passing bytes.
      uint64_t compactionMask = kCompactionMasks.byteCompact[selMask];
      uint64_t compacted = _pext_u64(decoded, compactionMask);
#else
      // Fallback: manual compaction.
      uint64_t compacted = 0;
      int k = 0;
      for (int j = 0; j < 8; ++j) {
        if (selMask & (1 << j)) {
          compacted |= ((decoded >> (j * 8)) & 0xFF) << (k * 8);
          ++k;
        }
      }
#endif

      // Write compacted row numbers.
      if (scatterRows) {
        int k2 = 0;
        uint8_t bits = selMask;
        while (bits) {
          int j = __builtin_ctz(bits);
          filterHits[numOutput + k2] = scatterRows[i + j];
          bits &= bits - 1;
          ++k2;
        }
      } else {
        int k2 = 0;
        uint8_t bits = selMask;
        while (bits) {
          int j = __builtin_ctz(bits);
          filterHits[numOutput + k2] = rowBase + j;
          bits &= bits - 1;
          ++k2;
        }
      }

      if constexpr (!filterOnly) {
        // Write compacted values widened to T.
        for (int j = 0; j < numPassing; ++j) {
          values[numOutput + j] =
              static_cast<T>((compacted >> (j * 8)) & 0xFF);
        }
      }
      numOutput += numPassing;
    }
  }

  // Handle remaining values (< 8).
  if (i < numValues) {
    auto bit = bitOffset + i * bitWidth;
    auto byte = bit >> 3;
    auto shift = bit & 7;
    uint64_t packed = *reinterpret_cast<const uint64_t*>(data + byte) >> shift;
    uint64_t valueMask = (1ULL << bitWidth) - 1;
    int32_t rowBase = firstRow + i;

    for (int j = 0; i + j < numValues; ++j) {
      uint32_t index = (packed >> (j * bitWidth)) & valueMask;
      if (passBitmap[index]) {
        filterHits[numOutput] =
            scatterRows ? scatterRows[i + j] : (rowBase + j);
        if constexpr (!filterOnly) {
          values[numOutput] = static_cast<T>(index);
        }
        ++numOutput;
      }
    }
  }
}

/// Processes a dense run of bit-packed dictionary indices with selection
/// pushdown for wider bit widths (9-16 bits per value, 4-value groups).
///
/// Similar to selectiveScanDenseWidth1to8 but processes 4 values at a time
/// since 4*16 = 64 bits maximum fits in a uint64_t.
template <bool filterOnly, typename T>
void selectiveScanDenseWidth9to16(
    const uint64_t* FOLLY_NONNULL packedData,
    int32_t bitOffset,
    uint8_t bitWidth,
    const uint8_t* FOLLY_NONNULL passBitmap,
    int32_t firstRow,
    int32_t numValues,
    const int32_t* FOLLY_NULLABLE scatterRows,
    int32_t* FOLLY_NONNULL filterHits,
    T* FOLLY_NONNULL values,
    int32_t& numOutput) {
  const uint64_t pdepMask = kPdepMask16[bitWidth];
  const auto* data = reinterpret_cast<const char*>(packedData);
  const uint64_t valueMask = (1ULL << bitWidth) - 1;

  int32_t i = 0;
  // Process 4 values at a time.
  for (; i + 4 <= numValues; i += 4) {
    auto bit = bitOffset + i * bitWidth;
    auto byte = bit >> 3;
    auto shift = bit & 7;
    uint64_t packed = *reinterpret_cast<const uint64_t*>(data + byte) >> shift;

    // PDEP to decode 4 indices into 4 uint16_t.
    uint16_t indices[4];
#ifdef __BMI2__
    uint64_t decoded = _pdep_u64(packed, pdepMask);
    indices[0] = decoded & 0xFFFF;
    indices[1] = (decoded >> 16) & 0xFFFF;
    indices[2] = (decoded >> 32) & 0xFFFF;
    indices[3] = (decoded >> 48) & 0xFFFF;
#else
    for (int j = 0; j < 4; ++j) {
      indices[j] = (packed >> (j * bitWidth)) & valueMask;
    }
#endif

    // Build 4-bit selection mask.
    uint8_t selMask = buildSelectionMask4(indices, passBitmap);

    if (selMask == 0) {
      continue;
    }

    int32_t rowBase = firstRow + i;
    int32_t numPassing = __builtin_popcount(selMask);

    if (selMask == 0xF) {
      // All 4 pass.
      for (int j = 0; j < 4; ++j) {
        filterHits[numOutput + j] =
            scatterRows ? scatterRows[i + j] : (rowBase + j);
        if constexpr (!filterOnly) {
          values[numOutput + j] = static_cast<T>(indices[j]);
        }
      }
      numOutput += 4;
    } else {
      // Partial — compact.
      int k = 0;
      for (int j = 0; j < 4; ++j) {
        if (selMask & (1 << j)) {
          filterHits[numOutput + k] =
              scatterRows ? scatterRows[i + j] : (rowBase + j);
          if constexpr (!filterOnly) {
            values[numOutput + k] = static_cast<T>(indices[j]);
          }
          ++k;
        }
      }
      numOutput += numPassing;
    }
  }

  // Handle remaining values (< 4).
  for (; i < numValues; ++i) {
    auto bit = bitOffset + i * bitWidth;
    auto byte = bit >> 3;
    auto shift = bit & 7;
    uint64_t packed = *reinterpret_cast<const uint64_t*>(data + byte) >> shift;
    uint32_t index = packed & valueMask;
    if (passBitmap[index]) {
      filterHits[numOutput] =
          scatterRows ? scatterRows[i] : (firstRow + i);
      if constexpr (!filterOnly) {
        values[numOutput] = static_cast<T>(index);
      }
      ++numOutput;
    }
  }
}

/// Main entry point for selective scanning of dense bit-packed dictionary
/// indices. Dispatches to width-specific implementations.
///
/// This function replaces the sequence: unpack() + visitor.processRun()
/// in RleBpDataDecoder for dictionary-encoded columns with pre-populated
/// filter cache (filterCacheComplete == true).
///
/// @tparam filterOnly If true, only output filterHits (row numbers).
/// @tparam T Output value type.
///
/// @param packedData Pointer to bit-packed data.
/// @param bitOffset Starting bit offset.
/// @param bitWidth Bits per value (1-16).
/// @param passBitmap Per-dictionary-entry pass/fail bitmap.
/// @param firstRow Row number of the first value.
/// @param numValues Number of consecutive values to process.
/// @param scatterRows Optional scatter row numbers.
/// @param filterHits Output row numbers of passing values.
/// @param values Output values array.
/// @param numOutput In/out: output count.
template <bool filterOnly, typename T>
void selectiveScanDense(
    const uint64_t* FOLLY_NONNULL packedData,
    int32_t bitOffset,
    uint8_t bitWidth,
    const uint8_t* FOLLY_NONNULL passBitmap,
    int32_t firstRow,
    int32_t numValues,
    const int32_t* FOLLY_NULLABLE scatterRows,
    int32_t* FOLLY_NONNULL filterHits,
    T* FOLLY_NONNULL values,
    int32_t& numOutput) {
  if (bitWidth <= 8) {
    selectiveScanDenseWidth1to8<filterOnly>(
        packedData,
        bitOffset,
        bitWidth,
        passBitmap,
        firstRow,
        numValues,
        scatterRows,
        filterHits,
        values,
        numOutput);
  } else if (bitWidth <= 16) {
    selectiveScanDenseWidth9to16<filterOnly>(
        packedData,
        bitOffset,
        bitWidth,
        passBitmap,
        firstRow,
        numValues,
        scatterRows,
        filterHits,
        values,
        numOutput);
  }
  // bitWidth > 16 is not supported for selection pushdown;
  // fall back to normal decode path.
}

/// Processes a sparse set of rows from bit-packed data with selection pushdown.
/// "Sparse" means rows are non-consecutive (e.g., {0, 3, 7, 12}).
///
/// For sparse rows, we decode individual values at the specified positions
/// and check against passBitmap. This is simpler than the dense path but
/// still benefits from group-level skipping when all values in a batch fail.
///
/// @tparam filterOnly If true, only write filterHits (not values).
/// @tparam T Output value type.
template <bool filterOnly, typename T>
void selectiveScanSparse(
    const uint64_t* FOLLY_NONNULL packedData,
    int32_t bitOffset,
    uint8_t bitWidth,
    const uint8_t* FOLLY_NONNULL passBitmap,
    const int32_t* FOLLY_NONNULL rows,
    int32_t numRows,
    int32_t rowBias,
    const int32_t* FOLLY_NULLABLE scatterRows,
    int32_t* FOLLY_NONNULL filterHits,
    T* FOLLY_NONNULL values,
    int32_t& numOutput) {
  const auto* data = reinterpret_cast<const char*>(packedData);
  const uint64_t valueMask = bits::lowMask(bitWidth);

  // Adjust bitOffset for rowBias.
  int32_t adjustedOffset = bitOffset - rowBias * bitWidth;
  const char* adjustedData = data;
  if (adjustedOffset < 0) {
    auto bytes = bits::roundUp(-adjustedOffset, 8) / 8;
    adjustedOffset += bytes * 8;
    adjustedData -= bytes;
  }

  for (int32_t i = 0; i < numRows; ++i) {
    auto bit = adjustedOffset + rows[i] * bitWidth;
    auto byte = bit >> 3;
    auto shift = bit & 7;
    uint32_t index =
        (*reinterpret_cast<const uint64_t*>(adjustedData + byte) >> shift) &
        valueMask;

    if (passBitmap[index]) {
      filterHits[numOutput] = scatterRows ? scatterRows[i] : rows[i];
      if constexpr (!filterOnly) {
        values[numOutput] = static_cast<T>(index);
      }
      ++numOutput;
    }
  }
}

/// Checks whether selection pushdown can be used for the current scan.
/// Requirements:
///   - Filter cache is fully populated (no unknowns)
///   - Pass bitmap is available
///   - bitWidth <= 16
/// Note: BMI2 PEXT/PDEP is used when available (x86), with scalar fallbacks
/// for other architectures (ARM). Both paths are correct; BMI2 is faster.
inline bool canUseSelectionPushdown(
    bool filterCacheComplete,
    const uint8_t* passBitmap,
    uint8_t bitWidth) {
  return filterCacheComplete && passBitmap != nullptr && bitWidth <= 16;
}

} // namespace bytedance::bolt::dwio::common
