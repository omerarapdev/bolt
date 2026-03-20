/*
 * Copyright (c) ByteDance Ltd. and/or its affiliates.
 * SPDX-License-Identifier: Apache-2.0
 */

#pragma once

#include "bolt/expression/SimpleFunctionAdapter.h"
#include "bolt/functions/Macros.h"
#include "bolt/functions/prestosql/json/JsonUtil.h"
#include "bolt/functions/prestosql/json/SIMDJsonExtractor.h"
#include "bolt/functions/prestosql/json/SIMDJsonUtil.h"
#include "bolt/functions/sparksql/VariantEncoding.h"
#include "bolt/type/Variant.h"

namespace bytedance::bolt::functions::sparksql {

template <typename T>
struct ParseJsonFunction {
  BOLT_DEFINE_FUNCTION_TYPES(T);

  FOLLY_ALWAYS_INLINE bool call(
      out_type<Variant>& result,
      const arg_type<Varchar>& json) {
    simdjson::dom::parser parser;
    simdjson::dom::element doc;
    auto error = parser.parse(json.data(), json.size()).get(doc);
    if (error) {
      return false;
    }

    variant::StringDictionary dict;
    // Pass 1: collect all keys for the dictionary
    collectKeys(doc, dict);
    dict.finalize();

    // Pass 2: encode
    std::string value;
    try {
      variant::SparkVariantEncoder::encode(doc, dict, value);
    } catch (...) {
      return false;
    }

    result.value.append(value);
    result.metadata.append(dict.serialize());
    return true;
  }

 private:
  void collectKeys(
      simdjson::dom::element ele,
      variant::StringDictionary& dict) {
    switch (ele.type()) {
      case simdjson::dom::element_type::OBJECT:
        for (auto field : ele.get_object()) {
          dict.add(field.key);
          collectKeys(field.value, dict);
        }
        break;
      case simdjson::dom::element_type::ARRAY:
        for (auto child : ele.get_array()) {
          collectKeys(child, dict);
        }
        break;
      default:
        break;
    }
  }
};

template <typename T>
struct VariantGetFunction {
  BOLT_DEFINE_FUNCTION_TYPES(T);

  FOLLY_ALWAYS_INLINE bool call(
      out_type<Varchar>& result,
      const arg_type<Variant>& variant,
      const arg_type<Varchar>& path) {
    // If it's a Spark binary variant (has metadata), extract directly from
    // binary
    auto processJson = [&](const StringView& jsonValue) {
      if (jsonValue.empty()) {
        return false;
      }
      if (path == "$") {
        if (jsonValue.size() >= 2 && jsonValue.data()[0] == '"' &&
            jsonValue.data()[jsonValue.size() - 1] == '"') {
          result.append(
              std::string_view(jsonValue.data() + 1, jsonValue.size() - 2));
        } else {
          result.append(jsonValue);
        }
        return true;
      }

      // Avoid writing into 'result' unless extraction succeeds.
      std::optional<std::string> extractedString;

      auto consumer = [&](auto&& extracted) {
        simdjson::ondemand::value val;
        if constexpr (std::is_same_v<
                          std::decay_t<decltype(extracted)>,
                          simdjson::ondemand::document>) {
          auto res = extracted.get_value();
          if (res.error())
            return res.error();
          val = res.value_unsafe();
        } else {
          val = extracted;
        }

        simdjson::ondemand::json_type type;
        if (val.type().get(type))
          return simdjson::INCORRECT_TYPE;

        if (type == simdjson::ondemand::json_type::string) {
          std::string_view sv;
          if (val.get_string(true).get(sv))
            return simdjson::INCORRECT_TYPE;
          extractedString.emplace(sv);
        } else {
          auto jsonStr = simdjson::to_json_string(val);
          if (jsonStr.error()) {
            return jsonStr.error();
          }
          extractedString.emplace(jsonStr.value());
        }
        return simdjson::SUCCESS;
      };

      simdjson::error_code error;
      try {
        error = simdJsonExtract(jsonValue, path, consumer);
      } catch (const std::exception&) {
        // SIMDJsonExtractor can throw on invalid JSON path. In that case, let
        // callers fall back to Spark VARIANT binary navigation.
        return false;
      }
      if (error == simdjson::SCALAR_DOCUMENT_AS_VALUE && path == "$") {
        simdjson::padded_string padded(jsonValue.data(), jsonValue.size());
        simdjson::ondemand::document doc;
        if (simdjsonParse(padded).get(doc) == simdjson::SUCCESS) {
          if (consumer(doc) != simdjson::SUCCESS) {
            return false;
          }
          if (!extractedString.has_value()) {
            return false;
          }
          result.append(*extractedString);
          return true;
        }
      }

      if (error != simdjson::SUCCESS || !extractedString.has_value()) {
        return false;
      }
      result.append(*extractedString);
      return true;
    };

    if (!variant.metadata.empty()) {
      auto decodedJson =
          variant::SparkVariantReader::decode(variant.value, variant.metadata);
      if (decodedJson == "null") {
        return false;
      }
      if (processJson(StringView(decodedJson))) {
        return true;
      }
      auto dictionary =
          variant::SparkVariantReader::parseDictionary(variant.metadata);
      auto compactValue = variant::SparkVariantReader::getSubVariantCompact(
          variant.value, dictionary, std::string_view(path));
      if (compactValue.has_value()) {
        const auto& decoded = compactValue.value();
        if (decoded.size() >= 2 && decoded.front() == '"' &&
            decoded.back() == '"') {
          result.append(decoded.substr(1, decoded.size() - 2));
        } else {
          result.append(decoded);
        }
        return true;
      }
      bool valueIsJson = false;
      if (dictionary.empty()) {
        simdjson::dom::parser parser;
        simdjson::dom::element doc;
        valueIsJson =
            parser.parse(variant.value.data(), variant.value.size()).get(doc) ==
            simdjson::SUCCESS;
      }
      if (!dictionary.empty() || !valueIsJson) {
        auto subValue = variant::SparkVariantReader::getSubVariant(
            variant.value, dictionary, std::string_view(path));

        if (!subValue.has_value()) {
          auto decodedJson = variant::SparkVariantReader::decode(
              variant.value, variant.metadata);
          if (decodedJson != "null") {
            return processJson(StringView(decodedJson));
          }
          return false;
        }

        StringView sv = subValue.value();
        if (!sv.empty() &&
            (sv.data()[0] & 0x03) == variant::BASIC_TYPE_PRIMITIVE &&
            (sv.data()[0] >> 2) == variant::PRIMITIVE_STRING) {
          if (sv.size() < 5) {
            return false;
          }
          uint32_t size;
          memcpy(&size, sv.data() + 1, 4);
          if (sv.size() < 5 + size) {
            return false;
          }
          result.append(std::string_view(sv.data() + 5, size));
          return true;
        }

        std::string decodedJson = variant::SparkVariantReader::decodeWithDict(
            sv, variant.metadata, dictionary);
        if (decodedJson.empty() || decodedJson == "null" ||
            decodedJson == "\"\"") {
          auto fallbackJson = variant::SparkVariantReader::decode(
              variant.value, variant.metadata);
          if (fallbackJson != "null") {
            return processJson(StringView(fallbackJson));
          }
          return false;
        }
        if (decodedJson.size() >= 2 && decodedJson.front() == '"' &&
            decodedJson.back() == '"') {
          result.append(decodedJson.substr(1, decodedJson.size() - 2));
        } else {
          result.append(decodedJson);
        }
        return true;
      }
    }

    // Fallback for raw JSON strings in the value blob (legacy or non-spark)
    return processJson(variant.value);
  }
};

} // namespace bytedance::bolt::functions::sparksql
