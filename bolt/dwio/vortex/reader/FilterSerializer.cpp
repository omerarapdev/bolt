/*
 * Copyright (c) ByteDance Ltd. and/or its affiliates.
 * SPDX-License-Identifier: Apache-2.0
 */

#include "bolt/dwio/vortex/reader/FilterSerializer.h"

#include <algorithm>
#include <cstring>

#include "bolt/type/filter/FilterBase.h"
#include "bolt/type/filter/FloatingPointRange.h"

namespace bytedance::bolt::vortex::reader {

void FilterSerializer::writeU8(std::vector<uint8_t>& buf, uint8_t val) {
  buf.push_back(val);
}

void FilterSerializer::writeU32(std::vector<uint8_t>& buf, uint32_t val) {
  uint8_t bytes[4];
  std::memcpy(bytes, &val, sizeof(val));
  buf.insert(buf.end(), bytes, bytes + 4);
}

void FilterSerializer::writeI64(std::vector<uint8_t>& buf, int64_t val) {
  uint8_t bytes[8];
  std::memcpy(bytes, &val, sizeof(val));
  buf.insert(buf.end(), bytes, bytes + 8);
}

void FilterSerializer::writeF64(std::vector<uint8_t>& buf, double val) {
  uint8_t bytes[8];
  std::memcpy(bytes, &val, sizeof(val));
  buf.insert(buf.end(), bytes, bytes + 8);
}

void FilterSerializer::writeBytes(
    std::vector<uint8_t>& buf,
    const char* data,
    uint32_t len) {
  writeU32(buf, len);
  buf.insert(buf.end(), data, data + len);
}

bool FilterSerializer::serializeFilter(
    std::vector<uint8_t>& buf,
    uint32_t fieldIndex,
    const common::Filter& filter) {
  switch (filter.kind()) {
    case common::FilterKind::kIsNull: {
      writeU32(buf, fieldIndex);
      writeU8(buf, kTagIsNull);
      return true;
    }
    case common::FilterKind::kIsNotNull: {
      writeU32(buf, fieldIndex);
      writeU8(buf, kTagIsNotNull);
      return true;
    }
    case common::FilterKind::kBigintRange: {
      auto& range = static_cast<const common::BigintRange&>(filter);
      writeU32(buf, fieldIndex);
      writeU8(buf, kTagBigintRange);
      writeI64(buf, range.lower());
      writeI64(buf, range.upper());
      // BigintRange is always bounded (no unbounded flag in the class).
      writeU8(buf, 0); // lower_unbounded = false
      writeU8(buf, 0); // upper_unbounded = false
      return true;
    }
    case common::FilterKind::kDoubleRange: {
      auto& range =
          static_cast<const common::FloatingPointRange<double>&>(filter);
      writeU32(buf, fieldIndex);
      writeU8(buf, kTagDoubleRange);
      writeF64(buf, range.lower());
      writeF64(buf, range.upper());
      writeU8(buf, range.lowerUnbounded() ? 1 : 0);
      writeU8(buf, range.upperUnbounded() ? 1 : 0);
      return true;
    }
    case common::FilterKind::kFloatRange: {
      // Promote float to double for the wire format.
      auto& range =
          static_cast<const common::FloatingPointRange<float>&>(filter);
      writeU32(buf, fieldIndex);
      writeU8(buf, kTagDoubleRange);
      writeF64(buf, static_cast<double>(range.lower()));
      writeF64(buf, static_cast<double>(range.upper()));
      writeU8(buf, range.lowerUnbounded() ? 1 : 0);
      writeU8(buf, range.upperUnbounded() ? 1 : 0);
      return true;
    }
    case common::FilterKind::kBytesRange: {
      auto& range = static_cast<const common::BytesRange&>(filter);
      writeU32(buf, fieldIndex);
      writeU8(buf, kTagBytesRange);
      if (range.isLowerUnbounded()) {
        writeBytes(buf, nullptr, 0);
      } else {
        writeBytes(
            buf, range.lower().data(), static_cast<uint32_t>(range.lower().size()));
      }
      if (range.isUpperUnbounded()) {
        writeBytes(buf, nullptr, 0);
      } else {
        writeBytes(
            buf, range.upper().data(), static_cast<uint32_t>(range.upper().size()));
      }
      return true;
    }
    case common::FilterKind::kBigintValuesUsingHashTable: {
      auto& vals =
          static_cast<const common::Filter&>(filter);
      // BigintValuesUsingHashTable implements IFilterWithValues<int64_t>.
      // Access values through the interface.
      auto* withValues = dynamic_cast<
          const common::IFilterWithValues<int64_t>*>(&filter);
      if (!withValues) {
        return false;
      }
      const auto& values = withValues->values();
      writeU32(buf, fieldIndex);
      writeU8(buf, kTagBigintValues);
      writeU32(buf, static_cast<uint32_t>(values.size()));
      for (auto v : values) {
        writeI64(buf, v);
      }
      return true;
    }
    case common::FilterKind::kBytesValues: {
      auto* withValues = dynamic_cast<
          const common::IFilterWithValues<StringView>*>(&filter);
      if (!withValues) {
        return false;
      }
      const auto& values = withValues->values();
      writeU32(buf, fieldIndex);
      writeU8(buf, kTagBytesValues);
      writeU32(buf, static_cast<uint32_t>(values.size()));
      for (const auto& sv : values) {
        writeBytes(buf, sv.data(), static_cast<uint32_t>(sv.size()));
      }
      return true;
    }
    default:
      // Unsupported filter type — will be post-filtered on Bolt side.
      return false;
  }
}

std::vector<uint8_t> FilterSerializer::serialize(
    const common::ScanSpec& scanSpec,
    const std::vector<std::string>& fieldNames) {
  std::vector<uint8_t> buf;
  // Reserve space for the filter count (will be patched later).
  writeU32(buf, 0);

  uint32_t filterCount = 0;

  // Iterate over top-level children of the ScanSpec.
  for (const auto& child : scanSpec.children()) {
    if (!child || !child->filter()) {
      continue;
    }

    // Find the field index by name.
    auto it = std::find(
        fieldNames.begin(), fieldNames.end(), child->fieldName());
    if (it == fieldNames.end()) {
      continue; // Field not in schema — skip.
    }
    uint32_t fieldIdx =
        static_cast<uint32_t>(std::distance(fieldNames.begin(), it));

    if (serializeFilter(buf, fieldIdx, *child->filter())) {
      ++filterCount;
    }
  }

  if (filterCount == 0) {
    return {}; // No pushable filters.
  }

  // Patch the filter count at the beginning.
  std::memcpy(buf.data(), &filterCount, sizeof(filterCount));
  return buf;
}

} // namespace bytedance::bolt::vortex::reader
