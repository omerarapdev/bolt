/*
 * Copyright (c) ByteDance Ltd. and/or its affiliates.
 * SPDX-License-Identifier: Apache-2.0
 */

#pragma once

#include <array>
#include <cstdint>

namespace bytedance::bolt::dwio::common {

/// Pre-computed PEXT byte/word compaction mask lookup tables for selection
/// pushdown. After PDEP decoding dictionary indices into individual bytes
/// (or uint16_t), these masks are used with PEXT to compact only the passing
/// values out of a group.

/// Computes a PEXT mask for byte-level compaction of 8 byte-sized values.
/// Given an 8-bit selectionMask, returns a 64-bit mask that selects the bytes
/// at positions corresponding to set bits. Used after PDEP decoding 8 values
/// into 8 bytes to extract only the passing values via PEXT.
///
/// Example: selectionMask = 0b00100101 → 0x0000FF00FF0000FF
///   (select bytes at positions 0, 2, 5)
constexpr uint64_t computeByteCompactionMask(uint8_t selectionMask) {
  uint64_t mask = 0;
  for (int i = 0; i < 8; ++i) {
    if (selectionMask & (1 << i)) {
      mask |= 0xFFULL << (i * 8);
    }
  }
  return mask;
}

/// Computes a PEXT mask for word-level compaction of 4 uint16_t values.
/// Given a 4-bit selectionMask, returns a 64-bit mask that selects the
/// 16-bit words at positions corresponding to set bits.
constexpr uint64_t computeWordCompactionMask(uint8_t selectionMask) {
  uint64_t mask = 0;
  for (int i = 0; i < 4; ++i) {
    if (selectionMask & (1 << i)) {
      mask |= 0xFFFFULL << (i * 16);
    }
  }
  return mask;
}

/// Pre-computed byte and word compaction masks for PEXT.
struct CompactionMaskTables {
  /// byteCompact[selectionMask]: PEXT mask to compact 8 bytes.
  uint64_t byteCompact[256];

  /// wordCompact[selectionMask]: PEXT mask to compact 4 uint16_t.
  uint64_t wordCompact[16];

  constexpr CompactionMaskTables() : byteCompact{}, wordCompact{} {
    for (int s = 0; s < 256; ++s) {
      byteCompact[s] = computeByteCompactionMask(s);
    }
    for (int s = 0; s < 16; ++s) {
      wordCompact[s] = computeWordCompactionMask(s);
    }
  }
};

/// Global constexpr instance of compaction mask tables.
inline constexpr CompactionMaskTables kCompactionMasks{};

} // namespace bytedance::bolt::dwio::common
