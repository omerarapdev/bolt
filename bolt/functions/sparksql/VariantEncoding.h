/*
 * Copyright (c) ByteDance Ltd. and/or its affiliates.
 * SPDX-License-Identifier: Apache-2.0
 */

#pragma once

#include <fmt/core.h>
#include <algorithm>
#include <map>
#include <string>
#include <vector>
#include "bolt/common/encode/Base64.h"
#include "bolt/common/memory/ByteStream.h"
#include "bolt/functions/prestosql/json/JsonUtil.h"
#include "bolt/type/StringView.h"
#include "simdjson.h"

namespace bytedance::bolt::functions::sparksql::variant {

// Spark Variant Constants (Spark 4.0)
static constexpr uint8_t VERSION = 1;

// Basic types (bits 0-1 of the header)
static constexpr uint8_t BASIC_TYPE_PRIMITIVE = 0;
static constexpr uint8_t BASIC_TYPE_OBJECT = 1;
static constexpr uint8_t BASIC_TYPE_ARRAY = 2;

// Primitive subtypes (bits 2-5 when basic type is 0)
static constexpr uint8_t PRIMITIVE_NULL = 0;
static constexpr uint8_t PRIMITIVE_TRUE = 1;
static constexpr uint8_t PRIMITIVE_FALSE = 2;
static constexpr uint8_t PRIMITIVE_INT1 = 3;
static constexpr uint8_t PRIMITIVE_INT2 = 4;
static constexpr uint8_t PRIMITIVE_INT4 = 5;
static constexpr uint8_t PRIMITIVE_INT8 = 6;
static constexpr uint8_t PRIMITIVE_DOUBLE = 7;
static constexpr uint8_t PRIMITIVE_DECIMAL4 = 10;
static constexpr uint8_t PRIMITIVE_DECIMAL8 = 11;
static constexpr uint8_t PRIMITIVE_DECIMAL16 = 12;
static constexpr uint8_t PRIMITIVE_FLOAT = 14;
static constexpr uint8_t PRIMITIVE_BINARY = 15;
static constexpr uint8_t PRIMITIVE_STRING = 16;

static constexpr uint32_t kInvalidDictionaryId =
    std::numeric_limits<uint32_t>::max();

class StringDictionary {
 public:
  uint32_t add(std::string_view str) {
    if (map_.find(std::string(str)) != map_.end()) {
      return 0; // Not used for ID during collection
    }
    map_[std::string(str)] = 0;
    list_.emplace_back(str);
    return 0;
  }

  void finalize() {
    sortedList_ = list_;
    std::sort(sortedList_.begin(), sortedList_.end());
    sortedMap_.clear();
    for (uint32_t i = 0; i < sortedList_.size(); ++i) {
      sortedMap_[sortedList_[i]] = i;
    }
  }

  std::string serialize() const {
    std::string result;
    result.push_back(VERSION);

    // Write number of entries (4 bytes)
    uint32_t n = sortedList_.size();
    result.append(reinterpret_cast<const char*>(&n), 4);

    // Write offsets (n+1) * 4 bytes
    uint32_t offset = 0;
    for (const auto& s : sortedList_) {
      result.append(reinterpret_cast<const char*>(&offset), 4);
      offset += s.size();
    }
    result.append(reinterpret_cast<const char*>(&offset), 4);

    // Write string data
    for (const auto& s : sortedList_) {
      result.append(s);
    }
    return result;
  }

  // Map from string to its sorted index
  uint32_t getSortedId(std::string_view str) const {
    auto it = sortedMap_.find(std::string(str));
    if (it != sortedMap_.end()) {
      return it->second;
    }
    return kInvalidDictionaryId;
  }

 private:
  std::vector<std::string> list_;
  std::map<std::string, uint32_t> map_;
  std::vector<std::string> sortedList_;
  std::map<std::string, uint32_t> sortedMap_;
};

struct EncodedValue {
  std::string data;
};

class SparkVariantEncoder {
 public:
  static void encode(
      simdjson::dom::element val,
      const StringDictionary& dict,
      std::string& out) {
    switch (val.type()) {
      case simdjson::dom::element_type::NULL_VALUE:
        out.push_back(PRIMITIVE_NULL << 2 | BASIC_TYPE_PRIMITIVE);
        break;
      case simdjson::dom::element_type::BOOL:
        if (val.get<bool>().value_unsafe()) {
          out.push_back(PRIMITIVE_TRUE << 2 | BASIC_TYPE_PRIMITIVE);
        } else {
          out.push_back(PRIMITIVE_FALSE << 2 | BASIC_TYPE_PRIMITIVE);
        }
        break;
      case simdjson::dom::element_type::INT64: {
        int64_t i = val.get<int64_t>().value_unsafe();
        if (i >= std::numeric_limits<int8_t>::min() &&
            i <= std::numeric_limits<int8_t>::max()) {
          out.push_back(PRIMITIVE_INT1 << 2 | BASIC_TYPE_PRIMITIVE);
          int8_t v = static_cast<int8_t>(i);
          out.append(reinterpret_cast<const char*>(&v), 1);
        } else if (
            i >= std::numeric_limits<int16_t>::min() &&
            i <= std::numeric_limits<int16_t>::max()) {
          out.push_back(PRIMITIVE_INT2 << 2 | BASIC_TYPE_PRIMITIVE);
          int16_t v = static_cast<int16_t>(i);
          out.append(reinterpret_cast<const char*>(&v), 2);
        } else if (
            i >= std::numeric_limits<int32_t>::min() &&
            i <= std::numeric_limits<int32_t>::max()) {
          out.push_back(PRIMITIVE_INT4 << 2 | BASIC_TYPE_PRIMITIVE);
          int32_t v = static_cast<int32_t>(i);
          out.append(reinterpret_cast<const char*>(&v), 4);
        } else {
          out.push_back(PRIMITIVE_INT8 << 2 | BASIC_TYPE_PRIMITIVE);
          out.append(reinterpret_cast<const char*>(&i), 8);
        }
        break;
      }
      case simdjson::dom::element_type::UINT64: {
        uint64_t u = val.get<uint64_t>().value_unsafe();
        if (u <= (uint64_t)std::numeric_limits<int64_t>::max()) {
          int64_t i = static_cast<int64_t>(u);
          if (i <= std::numeric_limits<int8_t>::max()) {
            out.push_back(PRIMITIVE_INT1 << 2 | BASIC_TYPE_PRIMITIVE);
            int8_t v = static_cast<int8_t>(i);
            out.append(reinterpret_cast<const char*>(&v), 1);
          } else if (i <= std::numeric_limits<int16_t>::max()) {
            out.push_back(PRIMITIVE_INT2 << 2 | BASIC_TYPE_PRIMITIVE);
            int16_t v = static_cast<int16_t>(i);
            out.append(reinterpret_cast<const char*>(&v), 2);
          } else if (i <= std::numeric_limits<int32_t>::max()) {
            out.push_back(PRIMITIVE_INT4 << 2 | BASIC_TYPE_PRIMITIVE);
            int32_t v = static_cast<int32_t>(i);
            out.append(reinterpret_cast<const char*>(&v), 4);
          } else {
            out.push_back(PRIMITIVE_INT8 << 2 | BASIC_TYPE_PRIMITIVE);
            out.append(reinterpret_cast<const char*>(&i), 8);
          }
        } else {
          // Fallback to double for very large unsigned integers to avoid
          // overflow
          double d = static_cast<double>(u);
          out.push_back(PRIMITIVE_DOUBLE << 2 | BASIC_TYPE_PRIMITIVE);
          out.append(reinterpret_cast<const char*>(&d), 8);
        }
        break;
      }
      case simdjson::dom::element_type::DOUBLE: {
        double d = val.get<double>().value_unsafe();
        out.push_back(PRIMITIVE_DOUBLE << 2 | BASIC_TYPE_PRIMITIVE);
        out.append(reinterpret_cast<const char*>(&d), 8);
        break;
      }
      case simdjson::dom::element_type::STRING: {
        std::string_view s = val.get<std::string_view>().value_unsafe();
        out.push_back(PRIMITIVE_STRING << 2 | BASIC_TYPE_PRIMITIVE);
        uint32_t size = s.size();
        out.append(reinterpret_cast<const char*>(&size), 4);
        out.append(s);
        break;
      }
      case simdjson::dom::element_type::ARRAY: {
        auto arr = val.get_array();
        std::vector<std::string> elements;
        for (auto element : arr) {
          std::string encoded;
          encode(element, dict, encoded);
          elements.push_back(std::move(encoded));
        }
        // Header for array: BASIC_TYPE_ARRAY (bits 0-1) | (offset_size << 2)
        // For simplicity, use 4-byte offsets (2)
        out.push_back(2 << 2 | BASIC_TYPE_ARRAY);
        uint32_t numElements = elements.size();
        out.append(reinterpret_cast<const char*>(&numElements), 4);

        uint32_t currentOffset = 0;
        for (const auto& e : elements) {
          out.append(reinterpret_cast<const char*>(&currentOffset), 4);
          currentOffset += e.size();
        }
        out.append(reinterpret_cast<const char*>(&currentOffset), 4);
        for (const auto& e : elements) {
          out.append(e);
        }
        break;
      }
      case simdjson::dom::element_type::OBJECT: {
        auto obj = val.get_object();
        struct Field {
          uint32_t id;
          std::string encodedValue;
        };
        std::vector<Field> fields;
        for (auto field : obj) {
          std::string encoded;
          encode(field.value, dict, encoded);
          uint32_t id = dict.getSortedId(field.key);
          if (id == kInvalidDictionaryId) {
            throw std::runtime_error(
                "Key not found in dictionary: " + std::string(field.key));
          }
          fields.push_back({id, std::move(encoded)});
        }

        // Spark requires fields to be sorted by their dictionary ID
        std::sort(
            fields.begin(), fields.end(), [](const Field& a, const Field& b) {
              return a.id < b.id;
            });

        // Header for object: BASIC_TYPE_OBJECT (bits 0-1) | (offset_size << 2)
        // | (id_size << 4) Use 4-byte offsets (2) and 4-byte IDs (2)
        out.push_back(2 << 4 | 2 << 2 | BASIC_TYPE_OBJECT);
        uint32_t numFields = fields.size();
        out.append(reinterpret_cast<const char*>(&numFields), 4);

        // Write dictionary IDs (4 bytes each)
        for (const auto& f : fields) {
          out.append(reinterpret_cast<const char*>(&f.id), 4);
        }

        // Write offsets
        uint32_t currentOffset = 0;
        for (const auto& f : fields) {
          out.append(reinterpret_cast<const char*>(&currentOffset), 4);
          currentOffset += f.encodedValue.size();
        }
        out.append(reinterpret_cast<const char*>(&currentOffset), 4);

        // Write values
        for (const auto& f : fields) {
          out.append(f.encodedValue);
        }
        break;
      }
    }
  }
};

class SparkVariantReader {
 public:
  static std::string decode(StringView value, StringView metadata) {
    if (value.empty())
      return "null";

    auto dictionary = parseDictionary(metadata);
    auto decoded = decodeImpl(value, metadata, dictionary);
    if (decoded == "null" && !metadata.empty()) {
      simdjson::dom::parser parser;
      simdjson::dom::element doc;
      if (parser.parse(value.data(), value.size()).get(doc) ==
          simdjson::SUCCESS) {
        return std::string(value.data(), value.size());
      }
    }
    if (decoded == "null") {
      auto compactDecoded = decodeCompact(value, dictionary);
      if (compactDecoded != "null") {
        return compactDecoded;
      }
    }
    return decoded;
  }

  static std::optional<StringView> getSubVariant(
      StringView value,
      const std::vector<std::string>& dictionary,
      std::string_view path) {
    if (path == "$") {
      return value;
    }

    if (path.empty() || path[0] != '$') {
      return std::nullopt;
    }

    StringView current = value;
    size_t pos = 1;

    auto parseQuotedKey = [&](char quote) -> std::optional<std::string> {
      std::string key;
      while (pos < path.size()) {
        if (path[pos] == '\\') {
          pos++;
          if (pos >= path.size())
            return std::nullopt;
          key.push_back(path[pos++]);
        } else if (path[pos] == quote) {
          pos++;
          return key;
        } else {
          key.push_back(path[pos++]);
        }
      }
      return std::nullopt;
    };

    while (pos < path.size()) {
      if (path[pos] == '.') {
        // Object access: $.key or $.'quoted key' or $."quoted key"
        pos++;
        if (pos >= path.size())
          return std::nullopt;

        std::string key;
        if (path[pos] == '\'' || path[pos] == '\"') {
          auto res = parseQuotedKey(path[pos++]);
          if (!res.has_value())
            return std::nullopt;
          key = std::move(res.value());
        } else {
          size_t end = path.find_first_of(".[", pos);
          key = std::string(path.substr(pos, end - pos));
          pos = (end == std::string_view::npos) ? path.size() : end;
        }

        if (key.empty())
          return std::nullopt;
        auto res = navigateObject(current, dictionary, key);
        if (!res.has_value())
          return std::nullopt;
        current = res.value();
      } else if (path[pos] == '[') {
        // Array access: $[index] or $['key'] or $["key"]
        pos++;
        if (pos >= path.size())
          return std::nullopt;

        while (pos < path.size() && std::isspace(path[pos]))
          pos++;

        if (pos < path.size() && (path[pos] == '\'' || path[pos] == '\"')) {
          auto res = parseQuotedKey(path[pos++]);
          if (!res.has_value())
            return std::nullopt;
          std::string key = std::move(res.value());

          while (pos < path.size() && std::isspace(path[pos]))
            pos++;
          if (pos >= path.size() || path[pos] != ']')
            return std::nullopt;
          pos++;

          auto navigateRes = navigateObject(current, dictionary, key);
          if (!navigateRes.has_value())
            return std::nullopt;
          current = navigateRes.value();
        } else {
          size_t end = path.find(']', pos);
          if (end == std::string_view::npos)
            return std::nullopt;
          std::string_view indexStr = path.substr(pos, end - pos);
          // Trim whitespace from indexStr
          while (!indexStr.empty() && std::isspace(indexStr.back()))
            indexStr.remove_suffix(1);
          while (!indexStr.empty() && std::isspace(indexStr.front()))
            indexStr.remove_prefix(1);

          if (indexStr.empty() ||
              !std::all_of(indexStr.begin(), indexStr.end(), ::isdigit)) {
            return std::nullopt;
          }

          uint32_t index = 0;
          try {
            index = std::stoul(std::string(indexStr));
          } catch (...) {
            return std::nullopt;
          }

          pos = end + 1;
          auto res = navigateArray(current, index);
          if (!res.has_value())
            return std::nullopt;
          current = res.value();
        }
      } else {
        return std::nullopt;
      }
    }
    return current;
  }

  static std::vector<std::string> parseDictionary(StringView metadata) {
    std::vector<std::string> dictionary;
    if (metadata.size() < 2) {
      return dictionary;
    }
    const char* base = metadata.data();
    uint8_t version = static_cast<uint8_t>(base[0]);
    if (version != VERSION) {
      return dictionary;
    }

    auto parseWithOffsets =
        [&](uint32_t n,
            size_t offsetWidth,
            const char* offsetsPtr) -> std::optional<std::vector<std::string>> {
      const size_t offsetsBytes = (static_cast<size_t>(n) + 1) * offsetWidth;
      if (metadata.size() < 5 + offsetsBytes) {
        return std::nullopt;
      }
      const char* dataPtr = offsetsPtr + offsetsBytes;
      const size_t dataBytes =
          static_cast<size_t>(metadata.data() + metadata.size() - dataPtr);

      std::vector<std::string> out;
      out.reserve(n);

      auto readOffset = [&](uint32_t i) -> uint32_t {
        if (offsetWidth == 4) {
          uint32_t off;
          memcpy(&off, offsetsPtr + i * 4, 4);
          return off;
        }
        if (offsetWidth == 2) {
          uint16_t off;
          memcpy(&off, offsetsPtr + i * 2, 2);
          return static_cast<uint32_t>(off);
        }
        return static_cast<uint8_t>(offsetsPtr[i]);
      };

      for (uint32_t i = 0; i < n; ++i) {
        const uint32_t start = readOffset(i);
        const uint32_t end = readOffset(i + 1);
        if (end < start || static_cast<size_t>(end) > dataBytes) {
          return std::nullopt;
        }
        out.emplace_back(dataPtr + start, end - start);
      }
      return out;
    };

    // Spark 4.0 dictionary format: VERSION (1 byte) + N (4 bytes) + offsets
    // with variable width (1/2/4 bytes) + string data.
    if (metadata.size() >= 5) {
      uint32_t n;
      memcpy(&n, base + 1, 4);
      const char* offsetsPtr = base + 5;

      // Try offset widths in descending order.
      for (auto width : {size_t{4}, size_t{2}, size_t{1}}) {
        auto parsed = parseWithOffsets(n, width, offsetsPtr);
        if (parsed.has_value()) {
          return std::move(*parsed);
        }
      }
    }

    uint8_t n8 = static_cast<uint8_t>(base[1]);
    size_t offsetsSize = static_cast<size_t>(n8) + 1;
    if (metadata.size() < 2 + offsetsSize) {
      return dictionary;
    }
    const char* offsetsPtr = base + 2;
    const char* dataPtr = offsetsPtr + offsetsSize;
    for (uint32_t i = 0; i < n8; ++i) {
      uint32_t start = static_cast<uint8_t>(offsetsPtr[i]);
      uint32_t end = static_cast<uint8_t>(offsetsPtr[i + 1]);
      if (end < start || dataPtr + end > metadata.data() + metadata.size()) {
        return std::vector<std::string>();
      }
      dictionary.push_back(std::string(dataPtr + start, end - start));
    }
    return dictionary;
  }

  // Returns true if 'metadata' looks like a Spark VARIANT dictionary blob.
  //
  // Note: parseDictionary() returns an empty vector both for a valid empty
  // dictionary (0 entries) and for invalid inputs. This helper allows callers
  // to distinguish these cases.
  static bool isValidDictionaryBlob(StringView metadata) {
    if (metadata.size() < 1) {
      return false;
    }
    const char* base = metadata.data();
    if (static_cast<uint8_t>(base[0]) != VERSION) {
      return false;
    }

    auto validateWithOffsets = [&](uint32_t n, size_t offsetWidth) -> bool {
      const size_t offsetsBytes = (static_cast<size_t>(n) + 1) * offsetWidth;
      if (metadata.size() < 5 + offsetsBytes) {
        return false;
      }
      const char* offsetsPtr = base + 5;
      const char* dataPtr = offsetsPtr + offsetsBytes;
      const size_t dataBytes =
          static_cast<size_t>(metadata.data() + metadata.size() - dataPtr);

      auto readOffset = [&](uint32_t i) -> uint32_t {
        if (offsetWidth == 4) {
          uint32_t off;
          memcpy(&off, offsetsPtr + i * 4, 4);
          return off;
        }
        if (offsetWidth == 2) {
          uint16_t off;
          memcpy(&off, offsetsPtr + i * 2, 2);
          return static_cast<uint32_t>(off);
        }
        return static_cast<uint8_t>(offsetsPtr[i]);
      };

      uint32_t prev = 0;
      for (uint32_t i = 0; i <= n; ++i) {
        const uint32_t off = readOffset(i);
        if (off < prev) {
          return false;
        }
        if (static_cast<size_t>(off) > dataBytes) {
          return false;
        }
        prev = off;
      }
      return true;
    };

    // Spark 4.0: VERSION + (uint32)N + offsets (1/2/4 bytes) + data.
    if (metadata.size() >= 5) {
      uint32_t n;
      memcpy(&n, base + 1, 4);
      if (validateWithOffsets(n, 4) || validateWithOffsets(n, 2) ||
          validateWithOffsets(n, 1)) {
        return true;
      }
    }

    // Fallback: 8-bit layout.
    if (metadata.size() < 2) {
      return false;
    }
    uint8_t n8 = static_cast<uint8_t>(base[1]);
    const size_t offsetsSize = static_cast<size_t>(n8) + 1;
    if (metadata.size() < 2 + offsetsSize) {
      return false;
    }
    const char* offsetsPtr = base + 2;
    const char* dataPtr = offsetsPtr + offsetsSize;
    const size_t dataBytes =
        static_cast<size_t>(metadata.data() + metadata.size() - dataPtr);

    uint32_t prev = 0;
    for (uint32_t i = 0; i <= n8; ++i) {
      uint32_t off = static_cast<uint8_t>(offsetsPtr[i]);
      if (off < prev) {
        return false;
      }
      if (static_cast<size_t>(off) > dataBytes) {
        return false;
      }
      prev = off;
    }
    return true;
  }

  static std::string decodeCompactValue(
      StringView value,
      const std::vector<std::string>& dictionary) {
    if (value.size() < 1) {
      return "null";
    }
    auto tag = static_cast<uint8_t>(value.data()[0]);
    if (tag == 0x00) {
      return "null";
    }
    // Compact string: low 2 bits == 1, length stored in upper 6 bits.
    // Examples observed from Spark 4.0:
    // - "v"  => 0x05 ('v')  (len=1)
    // - "ok" => 0x09 ('o''k') (len=2)
    // - "hello\nworld" => 0x2d (...11 bytes...) (len=11)
    if ((tag & 0x03) == 0x01) {
      const uint32_t len = static_cast<uint32_t>(tag >> 2);
      if (value.size() < 1 + len) {
        return "null";
      }
      std::string raw(value.data() + 1, len);
      std::string escaped = "\"";
      JsonEscape::escapeOutputString<true>(raw, escaped);
      escaped += "\"";
      return escaped;
    }
    if (tag == 0x20) {
      if (value.size() < 6) {
        return "null";
      }
      uint8_t scale = static_cast<uint8_t>(value.data()[1]);
      int32_t raw;
      memcpy(&raw, value.data() + 2, 4);
      bool neg = raw < 0;
      uint32_t absVal = static_cast<uint32_t>(neg ? -raw : raw);
      std::string digits = std::to_string(absVal);
      if (scale == 0) {
        return neg ? "-" + digits : digits;
      }
      if (digits.size() <= scale) {
        digits.insert(0, scale - digits.size() + 1, '0');
      }
      digits.insert(digits.size() - scale, 1, '.');
      return neg ? "-" + digits : digits;
    }

    // Compact containers may embed bit-coded primitive values. Delegate these
    // to the regular Spark (bit-coded) decoder.
    if ((tag & 0x03) == BASIC_TYPE_PRIMITIVE) {
      return decodeImpl(value, StringView(), dictionary);
    }
    if (tag == 0x03) {
      if (value.size() < 2) {
        return "null";
      }
      uint8_t num = static_cast<uint8_t>(value.data()[1]);
      size_t offsetsSize = static_cast<size_t>(num) + 1;
      if (value.size() < 2 + offsetsSize) {
        return "null";
      }
      const char* offsetsPtr = value.data() + 2;
      const char* dataPtr = offsetsPtr + offsetsSize;
      const uint32_t total = static_cast<uint8_t>(offsetsPtr[num]);
      const size_t dataBytes =
          static_cast<size_t>(value.data() + value.size() - dataPtr);
      if (static_cast<size_t>(total) > dataBytes) {
        return "null";
      }
      std::string res = "[";
      for (uint32_t i = 0; i < num; ++i) {
        const uint32_t start = static_cast<uint8_t>(offsetsPtr[i]);
        if (start > total) {
          return "null";
        }

        // Offsets in compact containers are start offsets. The end offset is
        // the smallest start offset greater than 'start', or 'total' if none.
        uint32_t end = total;
        for (uint32_t j = 0; j < num; ++j) {
          const uint32_t s = static_cast<uint8_t>(offsetsPtr[j]);
          if (s > start && s < end) {
            end = s;
          }
        }
        if (end < start) {
          return "null";
        }
        StringView slice(dataPtr + start, end - start);
        if (i > 0) {
          res += ",";
        }
        res += decodeCompactValue(slice, dictionary);
      }
      res += "]";
      return res;
    }
    if (tag == 0x02) {
      if (value.size() < 3) {
        return "null";
      }
      uint8_t num = static_cast<uint8_t>(value.data()[1]);
      if (value.size() < 2 + num + (num + 1)) {
        return "null";
      }
      const char* idsPtr = value.data() + 2;
      const char* offsetsPtr = idsPtr + num;
      const char* dataPtr = offsetsPtr + (num + 1);
      const uint32_t total = static_cast<uint8_t>(offsetsPtr[num]);
      const size_t dataBytes =
          static_cast<size_t>(value.data() + value.size() - dataPtr);
      if (static_cast<size_t>(total) > dataBytes) {
        return "null";
      }
      std::string res = "{";
      for (uint32_t i = 0; i < num; ++i) {
        uint32_t id = static_cast<uint8_t>(idsPtr[i]);
        const uint32_t start = static_cast<uint8_t>(offsetsPtr[i]);
        if (start > total) {
          return "null";
        }

        // Offsets in compact objects are start offsets for each field, not
        // necessarily in increasing order. Compute end as the next larger start
        // offset, or 'total' if none.
        uint32_t end = total;
        for (uint32_t j = 0; j < num; ++j) {
          const uint32_t s = static_cast<uint8_t>(offsetsPtr[j]);
          if (s > start && s < end) {
            end = s;
          }
        }
        if (end < start) {
          return "null";
        }
        std::string key = id < dictionary.size() ? dictionary[id]
                                                 : "key_" + std::to_string(id);
        std::string escapedKey = "\"";
        JsonEscape::escapeOutputString<true>(key, escapedKey);
        escapedKey += "\"";
        StringView slice(dataPtr + start, end - start);
        if (i > 0) {
          res += ",";
        }
        res += escapedKey + ":" + decodeCompactValue(slice, dictionary);
      }
      res += "}";
      return res;
    }
    return "null";
  }

  static std::string decodeCompact(
      StringView value,
      const std::vector<std::string>& dictionary) {
    return decodeCompactValue(value, dictionary);
  }

  static std::optional<std::string> getSubVariantCompact(
      StringView value,
      const std::vector<std::string>& dictionary,
      std::string_view path) {
    if (path.empty() || path[0] != '$') {
      return std::nullopt;
    }
    struct Token {
      bool isIndex;
      std::string_view key;
      int64_t index;
    };
    std::vector<Token> tokens;
    size_t i = 1;
    while (i < path.size()) {
      if (path[i] == '.') {
        ++i;
        size_t start = i;
        while (i < path.size() && path[i] != '.' && path[i] != '[') {
          ++i;
        }
        if (start == i) {
          return std::nullopt;
        }
        tokens.push_back({false, path.substr(start, i - start), 0});
      } else if (path[i] == '[') {
        ++i;
        size_t start = i;
        while (i < path.size() && path[i] != ']') {
          ++i;
        }
        if (i >= path.size()) {
          return std::nullopt;
        }
        auto idxView = path.substr(start, i - start);
        ++i;
        int64_t idx = 0;
        try {
          idx = folly::to<int64_t>(idxView);
        } catch (const std::exception&) {
          // Invalid index token (e.g. $[abc] or $["key"]). Let callers fall
          // back to the non-compact Spark VARIANT navigation logic.
          return std::nullopt;
        }
        tokens.push_back({true, {}, idx});
      } else {
        return std::nullopt;
      }
    }

    StringView current = value;
    for (const auto& token : tokens) {
      if (current.size() < 2) {
        return std::nullopt;
      }
      auto tag = static_cast<uint8_t>(current.data()[0]);
      if (!token.isIndex) {
        if (tag != 0x02) {
          return std::nullopt;
        }
        uint8_t num = static_cast<uint8_t>(current.data()[1]);
        if (current.size() < 2 + num + (num + 1)) {
          return std::nullopt;
        }
        const char* idsPtr = current.data() + 2;
        const char* offsetsPtr = idsPtr + num;
        const char* dataPtr = offsetsPtr + (num + 1);
        const uint32_t total = static_cast<uint8_t>(offsetsPtr[num]);
        const size_t dataBytes =
            static_cast<size_t>(current.data() + current.size() - dataPtr);
        if (static_cast<size_t>(total) > dataBytes) {
          return std::nullopt;
        }
        bool found = false;
        for (uint32_t idx = 0; idx < num; ++idx) {
          uint32_t id = static_cast<uint8_t>(idsPtr[idx]);
          std::string_view key = id < dictionary.size()
              ? std::string_view(dictionary[id])
              : std::string_view();
          if (key != token.key) {
            continue;
          }
          const uint32_t start = static_cast<uint8_t>(offsetsPtr[idx]);
          if (start > total) {
            return std::nullopt;
          }

          // Compact object offsets are per-field start offsets; compute end as
          // the next larger start offset (or 'total').
          uint32_t end = total;
          for (uint32_t j = 0; j < num; ++j) {
            const uint32_t s = static_cast<uint8_t>(offsetsPtr[j]);
            if (s > start && s < end) {
              end = s;
            }
          }
          if (end < start) {
            return std::nullopt;
          }
          current = StringView(dataPtr + start, end - start);
          found = true;
          break;
        }
        if (!found) {
          return std::nullopt;
        }
      } else {
        if (tag != 0x03) {
          return std::nullopt;
        }
        uint8_t num = static_cast<uint8_t>(current.data()[1]);
        if (token.index < 0 || token.index >= num) {
          return std::nullopt;
        }
        size_t offsetsSize = static_cast<size_t>(num) + 1;
        if (current.size() < 2 + offsetsSize) {
          return std::nullopt;
        }
        const char* offsetsPtr = current.data() + 2;
        const char* dataPtr = offsetsPtr + offsetsSize;
        const uint32_t total = static_cast<uint8_t>(offsetsPtr[num]);
        const size_t dataBytes =
            static_cast<size_t>(current.data() + current.size() - dataPtr);
        if (static_cast<size_t>(total) > dataBytes) {
          return std::nullopt;
        }

        const uint32_t start = static_cast<uint8_t>(offsetsPtr[token.index]);
        if (start > total) {
          return std::nullopt;
        }

        uint32_t end = total;
        for (uint32_t j = 0; j < num; ++j) {
          const uint32_t s = static_cast<uint8_t>(offsetsPtr[j]);
          if (s > start && s < end) {
            end = s;
          }
        }
        if (end < start) {
          return std::nullopt;
        }
        current = StringView(dataPtr + start, end - start);
      }
    }
    return decodeCompactValue(current, dictionary);
  }

  static std::string decodeWithDict(
      StringView value,
      StringView metadata,
      const std::vector<std::string>& dictionary) {
    return decodeImpl(value, metadata, dictionary);
  }

 private:
  static std::optional<size_t> widthFromCode(uint8_t code) {
    // Spark uses 0/1/2 to represent 1/2/4 bytes.
    if (code <= 2) {
      return static_cast<size_t>(1u) << code;
    }
    return std::nullopt;
  }

  static uint32_t readUIntLE(const char* p, size_t width) {
    if (width == 1) {
      return static_cast<uint8_t>(*p);
    }
    if (width == 2) {
      uint16_t v;
      memcpy(&v, p, 2);
      return static_cast<uint32_t>(v);
    }
    uint32_t v;
    memcpy(&v, p, 4);
    return v;
  }

  static std::optional<StringView> navigateObject(
      StringView value,
      const std::vector<std::string>& dictionary,
      std::string_view key) {
    if (value.empty())
      return std::nullopt;
    uint8_t header = value.data()[0];
    if ((header & 0x03) != BASIC_TYPE_OBJECT)
      return std::nullopt;

    const auto offsetWidth = widthFromCode((header >> 2) & 0x03);
    const auto idWidth = widthFromCode((header >> 4) & 0x03);
    if (!offsetWidth.has_value() || !idWidth.has_value()) {
      return std::nullopt;
    }

    if (value.size() < 5)
      return std::nullopt;
    uint32_t numFields;
    memcpy(&numFields, value.data() + 1, 4);

    // Object should have at least: 1 byte header, 4 bytes numFields,
    // numFields*idWidth bytes IDs, (numFields+1)*offsetWidth bytes offsets.
    const size_t idsBytes = static_cast<size_t>(numFields) * *idWidth;
    const size_t offsetsBytes =
        (static_cast<size_t>(numFields) + 1) * *offsetWidth;
    if (value.size() < 5 + idsBytes + offsetsBytes)
      return std::nullopt;

    const char* idsPtr = value.data() + 5;
    const char* offsetsPtr = idsPtr + idsBytes;
    const char* dataPtr = offsetsPtr + offsetsBytes;

    // Find key ID in dictionary.
    //
    // Spark dictionaries are often sorted, but relying on that in a reader is
    // brittle (and breaks if Spark changes the ordering). Use a linear scan.
    int32_t targetId = -1;
    for (uint32_t i = 0; i < dictionary.size(); ++i) {
      if (dictionary[i] == key) {
        targetId = static_cast<int32_t>(i);
        break;
      }
    }
    if (targetId == -1)
      return std::nullopt;

    // Binary search for targetId in field IDs (Spark requires IDs to be sorted
    // in object).
    uint32_t low = 0, high = numFields;
    while (low < high) {
      uint32_t mid = low + (high - low) / 2;
      uint32_t id = readUIntLE(idsPtr + mid * (*idWidth), *idWidth);
      if (id == (uint32_t)targetId) {
        uint32_t start =
            readUIntLE(offsetsPtr + mid * (*offsetWidth), *offsetWidth);
        uint32_t end =
            readUIntLE(offsetsPtr + (mid + 1) * (*offsetWidth), *offsetWidth);
        if (end < start || dataPtr + end > value.data() + value.size())
          return std::nullopt;
        return StringView(dataPtr + start, end - start);
      }
      if (id < (uint32_t)targetId) {
        low = mid + 1;
      } else {
        high = mid;
      }
    }
    return std::nullopt;
  }

  static std::optional<StringView> navigateArray(
      StringView value,
      uint32_t index) {
    if (value.empty())
      return std::nullopt;
    uint8_t header = value.data()[0];
    if ((header & 0x03) != BASIC_TYPE_ARRAY)
      return std::nullopt;

    const auto offsetWidth = widthFromCode((header >> 2) & 0x03);
    if (!offsetWidth.has_value()) {
      return std::nullopt;
    }

    if (value.size() < 5)
      return std::nullopt;
    uint32_t numElements;
    memcpy(&numElements, value.data() + 1, 4);
    if (index >= numElements)
      return std::nullopt;

    // Array should have at least: 1 byte header, 4 bytes numElements,
    // (numElements+1)*offsetWidth bytes offsets.
    const size_t offsetsBytes =
        (static_cast<size_t>(numElements) + 1) * *offsetWidth;
    if (value.size() < 5 + offsetsBytes)
      return std::nullopt;

    const char* offsetsPtr = value.data() + 5;
    const char* dataPtr = offsetsPtr + offsetsBytes;

    uint32_t start =
        readUIntLE(offsetsPtr + index * (*offsetWidth), *offsetWidth);
    uint32_t end =
        readUIntLE(offsetsPtr + (index + 1) * (*offsetWidth), *offsetWidth);
    if (end < start || dataPtr + end > value.data() + value.size())
      return std::nullopt;
    return StringView(dataPtr + start, end - start);
  }

  static std::string decodeImpl(
      StringView value,
      StringView metadata,
      const std::vector<std::string>& dictionary) {
    if (value.empty())
      return "null";

    uint8_t header = value.data()[0];
    uint8_t basicType = header & 0x03;

    if (basicType == BASIC_TYPE_PRIMITIVE) {
      uint8_t primitiveType = header >> 2;
      switch (primitiveType) {
        case PRIMITIVE_NULL:
          return "null";
        case PRIMITIVE_TRUE:
          return "true";
        case PRIMITIVE_FALSE:
          return "false";
        case PRIMITIVE_INT1: {
          if (value.size() < 2)
            return "null";
          int8_t v;
          memcpy(&v, value.data() + 1, 1);
          return std::to_string(v);
        }
        case PRIMITIVE_INT2: {
          if (value.size() < 3)
            return "null";
          int16_t v;
          memcpy(&v, value.data() + 1, 2);
          return std::to_string(v);
        }
        case PRIMITIVE_INT4: {
          if (value.size() < 5)
            return "null";
          int32_t v;
          memcpy(&v, value.data() + 1, 4);
          return std::to_string(v);
        }
        case PRIMITIVE_INT8: {
          if (value.size() < 9)
            return "null";
          int64_t v;
          memcpy(&v, value.data() + 1, 8);
          return std::to_string(v);
        }
        case PRIMITIVE_DOUBLE: {
          if (value.size() < 9)
            return "null";
          double v;
          memcpy(&v, value.data() + 1, 8);
          return fmt::format("{}", v);
        }
        case PRIMITIVE_FLOAT: {
          if (value.size() < 5)
            return "null";
          float v;
          memcpy(&v, value.data() + 1, 4);
          return fmt::format("{}", v);
        }
        case PRIMITIVE_STRING: {
          if (value.size() < 5)
            return "null";
          uint32_t size;
          memcpy(&size, value.data() + 1, 4);
          if (value.size() < 5 + size)
            return "null";
          std::string raw(value.data() + 5, size);
          std::string escaped = "\"";
          JsonEscape::escapeOutputString<true>(raw, escaped);
          escaped += "\"";
          return escaped;
        }
        case PRIMITIVE_BINARY: {
          if (value.size() < 5)
            return "null";
          uint32_t size;
          memcpy(&size, value.data() + 1, 4);
          if (value.size() < 5 + size)
            return "null";
          // Render binary as Base64 for Spark alignment
          return "\"" +
              bytedance::bolt::encoding::Base64::encode(
                     value.data() + 5, size) +
              "\"";
        }
      }
    } else if (basicType == BASIC_TYPE_ARRAY) {
      const auto offsetWidth = widthFromCode((header >> 2) & 0x03);
      if (!offsetWidth.has_value()) {
        return "null";
      }
      if (value.size() < 5)
        return "null";
      uint32_t numElements;
      memcpy(&numElements, value.data() + 1, 4);

      const size_t offsetsBytes =
          (static_cast<size_t>(numElements) + 1) * *offsetWidth;
      if (value.size() < 5 + offsetsBytes)
        return "null";

      std::string res = "[";
      const char* offsetsPtr = value.data() + 5;
      const char* dataPtr = offsetsPtr + offsetsBytes;
      for (uint32_t i = 0; i < numElements; ++i) {
        uint32_t start =
            readUIntLE(offsetsPtr + i * (*offsetWidth), *offsetWidth);
        uint32_t end =
            readUIntLE(offsetsPtr + (i + 1) * (*offsetWidth), *offsetWidth);
        if (end < start || dataPtr + end > value.data() + value.size())
          return "null";
        res += decodeImpl(
            StringView(dataPtr + start, end - start), metadata, dictionary);
        if (i < numElements - 1)
          res += ",";
      }
      res += "]";
      return res;
    } else if (basicType == BASIC_TYPE_OBJECT) {
      const auto offsetWidth = widthFromCode((header >> 2) & 0x03);
      const auto idWidth = widthFromCode((header >> 4) & 0x03);
      if (!offsetWidth.has_value() || !idWidth.has_value()) {
        return "null";
      }
      if (value.size() < 5)
        return "null";
      uint32_t numFields;
      memcpy(&numFields, value.data() + 1, 4);

      const size_t idsBytes = static_cast<size_t>(numFields) * *idWidth;
      const size_t offsetsBytes =
          (static_cast<size_t>(numFields) + 1) * *offsetWidth;
      if (value.size() < 5 + idsBytes + offsetsBytes)
        return "null";

      std::string res = "{";
      const char* idsPtr = value.data() + 5;
      const char* offsetsPtr = idsPtr + idsBytes;
      const char* dataPtr = offsetsPtr + offsetsBytes;

      for (uint32_t i = 0; i < numFields; ++i) {
        uint32_t id = readUIntLE(idsPtr + i * (*idWidth), *idWidth);
        std::string key = (id < dictionary.size())
            ? dictionary[id]
            : ("key_" + std::to_string(id));
        std::string escapedKey = "\"";
        JsonEscape::escapeOutputString<true>(key, escapedKey);
        escapedKey += "\"";
        res += escapedKey + ":";

        uint32_t start =
            readUIntLE(offsetsPtr + i * (*offsetWidth), *offsetWidth);
        uint32_t end =
            readUIntLE(offsetsPtr + (i + 1) * (*offsetWidth), *offsetWidth);
        if (end < start || dataPtr + end > value.data() + value.size())
          return "null";
        res += decodeImpl(
            StringView(dataPtr + start, end - start), metadata, dictionary);
        if (i < numFields - 1)
          res += ",";
      }
      res += "}";
      return res;
    }
    return "null";
  }
};

} // namespace bytedance::bolt::functions::sparksql::variant
