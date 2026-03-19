/*
 * Copyright (c) ByteDance Ltd. and/or its affiliates.
 * SPDX-License-Identifier: Apache-2.0
 */

#pragma once

#include <cstdint>
#include <string>
#include <vector>

#include "bolt/dwio/common/ScanSpec.h"

namespace bytedance::bolt::vortex::reader {

/**
 * Serializes Bolt ScanSpec filters into the binary protocol consumed by the
 * Vortex Rust FFI crate.
 *
 * Binary protocol:
 *   Message = [num_filters: u32] [Filter]*
 *   Filter  = [field_index: u32] [tag: u8] [payload...]
 *
 * Returns the serialized buffer. Unsupported filter types are silently skipped
 * (they remain for Bolt-side post-filtering).
 */
class FilterSerializer {
 public:
  /**
   * Serialize all pushable filters from the ScanSpec tree.
   *
   * @param scanSpec The root scan spec containing filters
   * @param fieldNames Ordered list of field names matching the file schema
   * @return Serialized binary buffer, empty if no filters to push
   */
  static std::vector<uint8_t> serialize(
      const common::ScanSpec& scanSpec,
      const std::vector<std::string>& fieldNames);

 private:
  // Tag constants matching the Rust deserializer.
  static constexpr uint8_t kTagIsNull = 0x01;
  static constexpr uint8_t kTagIsNotNull = 0x02;
  static constexpr uint8_t kTagBigintRange = 0x03;
  static constexpr uint8_t kTagDoubleRange = 0x04;
  static constexpr uint8_t kTagBytesRange = 0x05;
  static constexpr uint8_t kTagBigintValues = 0x06;
  static constexpr uint8_t kTagBytesValues = 0x07;
  static constexpr uint8_t kTagConjunction = 0x08;
  static constexpr uint8_t kTagDisjunction = 0x09;

  static void writeU8(std::vector<uint8_t>& buf, uint8_t val);
  static void writeU32(std::vector<uint8_t>& buf, uint32_t val);
  static void writeI64(std::vector<uint8_t>& buf, int64_t val);
  static void writeF64(std::vector<uint8_t>& buf, double val);
  static void writeBytes(
      std::vector<uint8_t>& buf,
      const char* data,
      uint32_t len);

  /**
   * Attempt to serialize a single filter for a given field.
   * Returns true if the filter was serialized, false if unsupported.
   */
  static bool serializeFilter(
      std::vector<uint8_t>& buf,
      uint32_t fieldIndex,
      const common::Filter& filter);
};

} // namespace bytedance::bolt::vortex::reader
