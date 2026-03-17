/*
 * Copyright (c) Facebook, Inc. and its affiliates.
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
 *
 * --------------------------------------------------------------------------
 * Copyright (c) ByteDance Ltd. and/or its affiliates.
 * SPDX-License-Identifier: Apache-2.0
 *
 * This file has been modified by ByteDance Ltd. and/or its affiliates on
 * 2025-11-11.
 *
 * Original file was released under the Apache License 2.0,
 * with the full license text available at:
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * This modified file is released under the same license.
 * --------------------------------------------------------------------------
 */

#include "bolt/expression/ExprToSubfieldFilter.h"
#include "bolt/expression/Expr.h"
#include "bolt/type/filter/Cast.h"
#include "bolt/type/filter/MapSubscriptFilter.h"

using namespace bytedance::bolt;
namespace bytedance::bolt::exec {
namespace {
VectorPtr toConstant(
    const core::TypedExprPtr& expr,
    core::ExpressionEvaluator* evaluator) {
  auto exprSet = evaluator->compile(expr);
  if (!exprSet->exprs()[0]->isConstant()) {
    return nullptr;
  }
  RowVector input(
      evaluator->pool(), ROW({}, {}), nullptr, 1, std::vector<VectorPtr>{});
  SelectivityVector rows(1);
  VectorPtr result;
  try {
    evaluator->evaluate(exprSet.get(), rows, input, result);
  } catch (const BoltUserError&) {
    return nullptr;
  }
  return result;
}

template <typename T>
T singleValue(const VectorPtr& vector) {
  auto simpleVector = vector->as<SimpleVector<T>>();
  BOLT_CHECK_NOT_NULL(simpleVector);
  return simpleVector->valueAt(0);
}

common::BigintRange* asBigintRange(std::unique_ptr<common::Filter>& filter) {
  return dynamic_cast<common::BigintRange*>(filter.get());
}

common::BigintMultiRange* asBigintMultiRange(
    std::unique_ptr<common::Filter>& filter) {
  return dynamic_cast<common::BigintMultiRange*>(filter.get());
}

template <typename T, typename U>
std::unique_ptr<T> asUniquePtr(std::unique_ptr<U> ptr) {
  return std::unique_ptr<T>(static_cast<T*>(ptr.release()));
}

template <typename T>
std::vector<int64_t>
toInt64List(const VectorPtr& vector, vector_size_t start, vector_size_t size) {
  auto ints = vector->as<SimpleVector<T>>();
  std::vector<int64_t> values;
  for (auto i = 0; i < size; i++) {
    values.push_back(ints->valueAt(start + i));
  }
  return values;
}

} // namespace

// Analyzes 'expr' to determine if it can be expressed as a subfield filter.
// Returns a pair of subfield and filter if so. Otherwise, throws.
//
// Supports all expressions supported by
// exec::ExprToSubfieldFilterParser::leafCallToSubfieldFilter + negations and
// disjunctions over same subfield.
//
//  Examples:
//    a = 1
//    a = 1 OR a > 10
//    not (a = 1)
std::pair<common::Subfield, std::unique_ptr<common::Filter>> toSubfieldFilter(
    const core::TypedExprPtr& expr,
    core::ExpressionEvaluator* evaluator) {
  if (auto call = std::dynamic_pointer_cast<const core::CallTypedExpr>(expr)) {
    if (call->name() == "or") {
      BOLT_CHECK_EQ(call->inputs().size(), 2);
      auto left = toSubfieldFilter(call->inputs()[0], evaluator);
      auto right = toSubfieldFilter(call->inputs()[1], evaluator);
      BOLT_CHECK(left.first == right.first);
      return {
          std::move(left.first),
          exec::ExprToSubfieldFilterParser::makeOrFilter(
              std::move(left.second), std::move(right.second))};
    }

    if (call->name() == "not") {
      const auto& input = call->inputs()[0];
      if (auto inner =
              std::dynamic_pointer_cast<const core::CallTypedExpr>(input)) {
        if (auto result =
                exec::ExprToSubfieldFilterParser::getInstance()
                    ->leafCallToSubfieldFilter(*inner, evaluator, true)) {
          return std::move(result.value());
        }
      }
    } else {
      if (auto result =
              exec::ExprToSubfieldFilterParser::getInstance()
                  ->leafCallToSubfieldFilter(*call, evaluator, false)) {
        return std::move(result.value());
      }
    }
  }
  BOLT_UNSUPPORTED(
      "Unsupported expression for range filter: {}", expr->toString());
}

std::shared_ptr<ExprToSubfieldFilterParser>
    ExprToSubfieldFilterParser::parser_ =
        std::make_shared<PrestoExprToSubfieldFilterParser>();

// static
bool ExprToSubfieldFilterParser::toSubfield(
    const core::ITypedExpr* field,
    common::Subfield& subfield) {
  std::vector<std::unique_ptr<common::Subfield::PathElement>> path;
  for (auto* current = field;;) {
    if (auto* fieldAccess =
            dynamic_cast<const core::FieldAccessTypedExpr*>(current)) {
      path.push_back(
          std::make_unique<common::Subfield::NestedField>(fieldAccess->name()));
    } else if (
        auto* dereference =
            dynamic_cast<const core::DereferenceTypedExpr*>(current)) {
      const auto& name = dereference->name();
      // When the field name is empty string, it typically means that the
      // field name was not set in the parent type.
      if (name.empty()) {
        return false;
      }
      path.push_back(std::make_unique<common::Subfield::NestedField>(name));
    } else if (dynamic_cast<const core::InputTypedExpr*>(current) == nullptr) {
      return false;
    } else {
      break;
    }

    if (current->inputs().empty()) {
      break;
    }
    if (current->inputs().size() != 1) {
      return false;
    }
    current = current->inputs()[0].get();
    if (current == nullptr) {
      return false;
    }
  }
  std::reverse(path.begin(), path.end());
  subfield = common::Subfield(std::move(path));
  return true;
}

// static
std::unique_ptr<common::Filter> ExprToSubfieldFilterParser::makeNotEqualFilter(
    const core::TypedExprPtr& valueExpr,
    core::ExpressionEvaluator* evaluator) {
  auto value = toConstant(valueExpr, evaluator);
  if (!value) {
    return nullptr;
  }

  std::unique_ptr<common::Filter> lessThanFilter =
      makeLessThanFilter(valueExpr, evaluator);
  if (!lessThanFilter) {
    return nullptr;
  }
  std::unique_ptr<common::Filter> greaterThanFilter =
      makeGreaterThanFilter(valueExpr, evaluator);
  if (!greaterThanFilter) {
    return nullptr;
  }

  if (value->typeKind() == TypeKind::TINYINT ||
      value->typeKind() == TypeKind::SMALLINT ||
      value->typeKind() == TypeKind::INTEGER ||
      value->typeKind() == TypeKind::BIGINT) {
    // Cast lessThanFilter and greaterThanFilter to
    // std::unique_ptr<common::BigintRange>.
    std::vector<std::unique_ptr<common::BigintRange>> ranges;
    auto lessRange =
        dynamic_cast<common::BigintRange*>(lessThanFilter.release());
    BOLT_CHECK_NOT_NULL(lessRange, "Less-than range is null");
    ranges.emplace_back(std::unique_ptr<common::BigintRange>(lessRange));

    auto greaterRange =
        dynamic_cast<common::BigintRange*>(greaterThanFilter.release());
    BOLT_CHECK_NOT_NULL(greaterRange, "Greater-than range is null");
    ranges.emplace_back(std::unique_ptr<common::BigintRange>(greaterRange));

    return std::make_unique<common::BigintMultiRange>(std::move(ranges), false);
  } else if (value->typeKind() == TypeKind::HUGEINT) {
    BOLT_NYI();
  } else {
    std::vector<std::unique_ptr<common::Filter>> filters;
    filters.emplace_back(std::move(lessThanFilter));
    filters.emplace_back(std::move(greaterThanFilter));
    return std::make_unique<common::MultiRange>(
        std::move(filters), false, false);
  }
}

// static
std::unique_ptr<common::Filter> ExprToSubfieldFilterParser::makeEqualFilter(
    const core::TypedExprPtr& valueExpr,
    core::ExpressionEvaluator* evaluator) {
  auto value = toConstant(valueExpr, evaluator);
  if (!value) {
    return nullptr;
  }
  switch (value->typeKind()) {
    case TypeKind::BOOLEAN:
      return boolEqual(singleValue<bool>(value));
    case TypeKind::TINYINT:
      return equal(singleValue<int8_t>(value));
    case TypeKind::SMALLINT:
      return equal(singleValue<int16_t>(value));
    case TypeKind::INTEGER:
      return equal(singleValue<int32_t>(value));
    case TypeKind::BIGINT:
      return equal(singleValue<int64_t>(value));
    case TypeKind::HUGEINT:
      return equalHugeint(singleValue<int128_t>(value));
    case TypeKind::VARCHAR:
      return equal(std::string(singleValue<StringView>(value)));
    case TypeKind::TIMESTAMP:
      return equal(singleValue<Timestamp>(value));
    default:
      return nullptr;
  }
}

// static
std::unique_ptr<common::Filter>
ExprToSubfieldFilterParser::makeGreaterThanFilter(
    const core::TypedExprPtr& lowerExpr,
    core::ExpressionEvaluator* evaluator) {
  auto lower = toConstant(lowerExpr, evaluator);
  if (!lower) {
    return nullptr;
  }
  switch (lower->typeKind()) {
    case TypeKind::TINYINT:
      return greaterThan(singleValue<int8_t>(lower));
    case TypeKind::SMALLINT:
      return greaterThan(singleValue<int16_t>(lower));
    case TypeKind::INTEGER:
      return greaterThan(singleValue<int32_t>(lower));
    case TypeKind::BIGINT:
      return greaterThan(singleValue<int64_t>(lower));
    case TypeKind::HUGEINT:
      return greaterThanHugeint(singleValue<int128_t>(lower));
    case TypeKind::DOUBLE:
      return greaterThanDouble(singleValue<double>(lower));
    case TypeKind::REAL:
      return greaterThanFloat(singleValue<float>(lower));
    case TypeKind::VARCHAR:
      return greaterThan(std::string(singleValue<StringView>(lower)));
    case TypeKind::TIMESTAMP:
      return greaterThan(singleValue<Timestamp>(lower));
    default:
      return nullptr;
  }
}

// static
std::unique_ptr<common::Filter> ExprToSubfieldFilterParser::makeLessThanFilter(
    const core::TypedExprPtr& upperExpr,
    core::ExpressionEvaluator* evaluator) {
  auto upper = toConstant(upperExpr, evaluator);
  if (!upper) {
    return nullptr;
  }
  switch (upper->typeKind()) {
    case TypeKind::TINYINT:
      return lessThan(singleValue<int8_t>(upper));
    case TypeKind::SMALLINT:
      return lessThan(singleValue<int16_t>(upper));
    case TypeKind::INTEGER:
      return lessThan(singleValue<int32_t>(upper));
    case TypeKind::BIGINT:
      return lessThan(singleValue<int64_t>(upper));
    case TypeKind::HUGEINT:
      return lessThanHugeint(singleValue<int128_t>(upper));
    case TypeKind::DOUBLE:
      return lessThanDouble(singleValue<double>(upper));
    case TypeKind::REAL:
      return lessThanFloat(singleValue<float>(upper));
    case TypeKind::VARCHAR:
      return lessThan(std::string(singleValue<StringView>(upper)));
    case TypeKind::TIMESTAMP:
      return lessThan(singleValue<Timestamp>(upper));
    default:
      return nullptr;
  }
}

// static
std::unique_ptr<common::Filter>
ExprToSubfieldFilterParser::makeLessThanOrEqualFilter(
    const core::TypedExprPtr& upperExpr,
    core::ExpressionEvaluator* evaluator) {
  auto upper = toConstant(upperExpr, evaluator);
  if (!upper) {
    return nullptr;
  }
  switch (upper->typeKind()) {
    case TypeKind::TINYINT:
      return lessThanOrEqual(singleValue<int8_t>(upper));
    case TypeKind::SMALLINT:
      return lessThanOrEqual(singleValue<int16_t>(upper));
    case TypeKind::INTEGER:
      return lessThanOrEqual(singleValue<int32_t>(upper));
    case TypeKind::BIGINT:
      return lessThanOrEqual(singleValue<int64_t>(upper));
    case TypeKind::HUGEINT:
      return lessThanOrEqualHugeint(singleValue<int128_t>(upper));
    case TypeKind::DOUBLE:
      return lessThanOrEqualDouble(singleValue<double>(upper));
    case TypeKind::REAL:
      return lessThanOrEqualFloat(singleValue<float>(upper));
    case TypeKind::VARCHAR:
      return lessThanOrEqual(std::string(singleValue<StringView>(upper)));
    case TypeKind::TIMESTAMP:
      return lessThanOrEqual(singleValue<Timestamp>(upper));
    default:
      return nullptr;
  }
}

// static
std::unique_ptr<common::Filter>
ExprToSubfieldFilterParser::makeGreaterThanOrEqualFilter(
    const core::TypedExprPtr& lowerExpr,
    core::ExpressionEvaluator* evaluator) {
  auto lower = toConstant(lowerExpr, evaluator);
  if (!lower) {
    return nullptr;
  }
  switch (lower->typeKind()) {
    case TypeKind::TINYINT:
      return greaterThanOrEqual(singleValue<int8_t>(lower));
    case TypeKind::SMALLINT:
      return greaterThanOrEqual(singleValue<int16_t>(lower));
    case TypeKind::INTEGER:
      return greaterThanOrEqual(singleValue<int32_t>(lower));
    case TypeKind::BIGINT:
      return greaterThanOrEqual(singleValue<int64_t>(lower));
    case TypeKind::HUGEINT:
      return greaterThanOrEqualHugeint(singleValue<int128_t>(lower));
    case TypeKind::DOUBLE:
      return greaterThanOrEqualDouble(singleValue<double>(lower));
    case TypeKind::REAL:
      return greaterThanOrEqualFloat(singleValue<float>(lower));
    case TypeKind::VARCHAR:
      return greaterThanOrEqual(std::string(singleValue<StringView>(lower)));
    case TypeKind::TIMESTAMP:
      return greaterThanOrEqual(singleValue<Timestamp>(lower));
    default:
      return nullptr;
  }
}

// static
std::unique_ptr<common::Filter> ExprToSubfieldFilterParser::makeInFilter(
    const core::TypedExprPtr& expr,
    core::ExpressionEvaluator* evaluator,
    bool negated) {
  auto vector = toConstant(expr, evaluator);
  if (!(vector && vector->type()->isArray())) {
    return nullptr;
  }

  auto arrayVector = vector->valueVector()->as<ArrayVector>();
  auto index = vector->as<ConstantVector<ComplexType>>()->index();
  auto offset = arrayVector->offsetAt(index);
  auto size = arrayVector->sizeAt(index);
  auto elements = arrayVector->elements();

  auto elementType = arrayVector->type()->asArray().elementType();
  switch (elementType->kind()) {
    case TypeKind::TINYINT: {
      auto values = toInt64List<int8_t>(elements, offset, size);
      return negated ? notIn(values) : in(values);
    }
    case TypeKind::SMALLINT: {
      auto values = toInt64List<int16_t>(elements, offset, size);
      return negated ? notIn(values) : in(values);
    }
    case TypeKind::INTEGER: {
      auto values = toInt64List<int32_t>(elements, offset, size);
      return negated ? notIn(values) : in(values);
    }
    case TypeKind::BIGINT: {
      auto values = toInt64List<int64_t>(elements, offset, size);
      return negated ? notIn(values) : in(values);
    }
    case TypeKind::VARCHAR: {
      auto stringElements = elements->as<SimpleVector<StringView>>();
      std::vector<std::string> values;
      values.reserve(size);
      for (auto i = 0; i < size; i++) {
        values.push_back(std::string(stringElements->valueAt(offset + i)));
      }
      if (negated) {
        return notIn(values);
      }
      return in(values);
    }
    default:
      return nullptr;
  }
}

// static
std::unique_ptr<common::Filter> ExprToSubfieldFilterParser::makeBetweenFilter(
    const core::TypedExprPtr& lowerExpr,
    const core::TypedExprPtr& upperExpr,
    core::ExpressionEvaluator* evaluator,
    bool negated) {
  auto lower = toConstant(lowerExpr, evaluator);
  if (!lower) {
    return nullptr;
  }
  auto upper = toConstant(upperExpr, evaluator);
  if (!upper) {
    return nullptr;
  }
  switch (lower->typeKind()) {
    case TypeKind::INTEGER:
      if (negated) {
        return notBetween(
            singleValue<int32_t>(lower), singleValue<int32_t>(upper));
      }
      return between(singleValue<int32_t>(lower), singleValue<int32_t>(upper));
    case TypeKind::BIGINT:
      if (negated) {
        return notBetween(
            singleValue<int64_t>(lower), singleValue<int64_t>(upper));
      }
      return between(singleValue<int64_t>(lower), singleValue<int64_t>(upper));
    case TypeKind::DOUBLE:
      return negated
          ? nullptr
          : betweenDouble(
                singleValue<double>(lower), singleValue<double>(upper));
    case TypeKind::REAL:
      return negated
          ? nullptr
          : betweenFloat(singleValue<float>(lower), singleValue<float>(upper));
    case TypeKind::VARCHAR:
      if (negated) {
        return notBetween(
            std::string(singleValue<StringView>(lower)),
            std::string(singleValue<StringView>(upper)));
      }
      return between(
          std::string(singleValue<StringView>(lower)),
          std::string(singleValue<StringView>(upper)));
    case TypeKind::TIMESTAMP:
      return negated
          ? nullptr
          : between(
                singleValue<Timestamp>(lower), singleValue<Timestamp>(upper));
    default:
      return nullptr;
  }
}

// static
std::unique_ptr<common::Filter> ExprToSubfieldFilterParser::makeOrFilter(
    std::unique_ptr<common::Filter> a,
    std::unique_ptr<common::Filter> b) {
  if (asBigintRange(a) && asBigintRange(b)) {
    return bigintOr(
        asUniquePtr<common::BigintRange>(std::move(a)),
        asUniquePtr<common::BigintRange>(std::move(b)));
  }

  if (asBigintRange(a) && asBigintMultiRange(b)) {
    const auto& ranges = asBigintMultiRange(b)->ranges();
    std::vector<std::unique_ptr<common::BigintRange>> newRanges;
    newRanges.emplace_back(asUniquePtr<common::BigintRange>(std::move(a)));
    for (const auto& range : ranges) {
      newRanges.emplace_back(asUniquePtr<common::BigintRange>(range->clone()));
    }

    std::sort(
        newRanges.begin(), newRanges.end(), [](const auto& a, const auto& b) {
          return a->lower() < b->lower();
        });

    return std::make_unique<common::BigintMultiRange>(
        std::move(newRanges), false);
  }

  if (asBigintMultiRange(a) && asBigintRange(b)) {
    return makeOrFilter(std::move(b), std::move(a));
  }

  return orFilter(std::move(a), std::move(b));
}

namespace {
std::optional<std::pair<common::Subfield, std::unique_ptr<common::Filter>>>
combine(common::Subfield& subfield, std::unique_ptr<common::Filter>& filter) {
  if (filter != nullptr) {
    return std::make_pair(std::move(subfield), std::move(filter));
  }

  return std::nullopt;
}

/// Check if 'expr' is a map subscript call (element_at or subscript).
const core::CallTypedExpr* asMapSubscriptCall(const core::ITypedExpr* expr) {
  auto* call = dynamic_cast<const core::CallTypedExpr*>(expr);
  if (!call) {
    return nullptr;
  }
  if (call->name() != "element_at" && call->name() != "subscript") {
    return nullptr;
  }
  if (call->inputs().size() != 2) {
    return nullptr;
  }
  return call;
}

/// Extract the literal prefix from a LIKE pattern.
/// Returns the prefix if the pattern is "prefix%" (no wildcards before %).
/// Returns empty string if the pattern is not a simple prefix pattern.
std::string extractLikePrefix(const std::string& pattern) {
  if (pattern.empty() || pattern.back() != '%') {
    return {};
  }
  std::string prefix;
  bool escaped = false;
  for (size_t i = 0; i < pattern.size() - 1; ++i) {
    if (escaped) {
      prefix += pattern[i];
      escaped = false;
      continue;
    }
    if (pattern[i] == '\\') {
      escaped = true;
      continue;
    }
    if (pattern[i] == '%' || pattern[i] == '_') {
      return {};
    }
    prefix += pattern[i];
  }
  return prefix;
}

/// Compute the exclusive upper bound of a prefix for BytesRange
/// construction. Returns empty string if unbounded (all bytes are 0xFF).
std::string computePrefixUpperBound(const std::string& prefix) {
  std::string upper = prefix;
  while (!upper.empty()) {
    auto lastByte = static_cast<unsigned char>(upper.back());
    if (lastByte < 0xFF) {
      upper.back() = static_cast<char>(lastByte + 1);
      return upper;
    }
    upper.pop_back();
  }
  return {};
}

/// Create a BytesRange filter from a prefix string for row group pruning.
/// The range is [prefix, upperBound) where upperBound is the prefix with
/// the last byte incremented.
std::unique_ptr<common::Filter> makeBytesRangeFromPrefix(
    const std::string& prefix) {
  auto upperBound = computePrefixUpperBound(prefix);
  if (!upperBound.empty()) {
    return std::make_unique<common::BytesRange>(
        prefix,
        /*lowerUnbounded=*/false,
        /*lowerExclusive=*/false,
        std::move(upperBound),
        /*upperUnbounded=*/false,
        /*upperExclusive=*/true,
        /*nullAllowed=*/false);
  } else {
    // Prefix is all 0xFF bytes: match everything >= prefix.
    return std::make_unique<common::BytesRange>(
        prefix,
        /*lowerUnbounded=*/false,
        /*lowerExclusive=*/false,
        /*upper=*/std::string{},
        /*upperUnbounded=*/true,
        /*upperExclusive=*/false,
        /*nullAllowed=*/false);
  }
}

} // namespace

std::optional<std::pair<common::Subfield, std::unique_ptr<common::Filter>>>
PrestoExprToSubfieldFilterParser::leafCallToSubfieldFilter(
    const core::CallTypedExpr& call,
    core::ExpressionEvaluator* evaluator,
    bool negated) {
  if (call.inputs().empty()) {
    return std::nullopt;
  }

  const auto* leftSide = call.inputs()[0].get();

  // Classify the left side of the comparison expression.
  // We support three patterns:
  //   1. Direct column reference: toSubfield succeeds (e.g., "a < 10")
  //   2. Map subscript: element_at(map_col, key) or subscript(map_col, key)
  //   3. Cast expression: cast(col as type)
  enum class LeftSideKind { kSubfield, kMapSubscript, kCast, kUnknown };
  LeftSideKind leftKind = LeftSideKind::kUnknown;
  common::Subfield subfield;
  const core::CallTypedExpr* subscriptCall = nullptr;
  const core::CastTypedExpr* castExpr = nullptr;

  if (toSubfield(leftSide, subfield)) {
    leftKind = LeftSideKind::kSubfield;
  } else if ((subscriptCall = asMapSubscriptCall(leftSide)) != nullptr) {
    if (toSubfield(subscriptCall->inputs()[0].get(), subfield)) {
      leftKind = LeftSideKind::kMapSubscript;
    }
  } else if (
      (castExpr = dynamic_cast<const core::CastTypedExpr*>(leftSide)) !=
      nullptr) {
    if (castExpr->inputs().size() == 1 &&
        toSubfield(castExpr->inputs()[0].get(), subfield)) {
      leftKind = LeftSideKind::kCast;
    }
  }

  if (leftKind == LeftSideKind::kUnknown) {
    return std::nullopt;
  }

  // Handle is_null specially — it doesn't have a value operand and
  // only makes sense for direct subfield references.
  if (call.name() == "is_null") {
    if (leftKind == LeftSideKind::kSubfield) {
      if (negated) {
        return std::make_pair(std::move(subfield), isNotNull());
      }
      return std::make_pair(std::move(subfield), isNull());
    }
    return std::nullopt;
  }

  // Create the value filter based on the comparison operator.
  std::unique_ptr<common::Filter> valueFilter;
  if (call.name() == "eq") {
    valueFilter = negated ? makeNotEqualFilter(call.inputs()[1], evaluator)
                          : makeEqualFilter(call.inputs()[1], evaluator);
  } else if (call.name() == "neq") {
    valueFilter = negated ? makeEqualFilter(call.inputs()[1], evaluator)
                          : makeNotEqualFilter(call.inputs()[1], evaluator);
  } else if (call.name() == "lte") {
    valueFilter = negated
        ? makeGreaterThanFilter(call.inputs()[1], evaluator)
        : makeLessThanOrEqualFilter(call.inputs()[1], evaluator);
  } else if (call.name() == "lt") {
    valueFilter = negated
        ? makeGreaterThanOrEqualFilter(call.inputs()[1], evaluator)
        : makeLessThanFilter(call.inputs()[1], evaluator);
  } else if (call.name() == "gte") {
    valueFilter = negated ? makeLessThanFilter(call.inputs()[1], evaluator)
                          : makeGreaterThanOrEqualFilter(
                                call.inputs()[1], evaluator);
  } else if (call.name() == "gt") {
    valueFilter = negated
        ? makeLessThanOrEqualFilter(call.inputs()[1], evaluator)
        : makeGreaterThanFilter(call.inputs()[1], evaluator);
  } else if (call.name() == "between") {
    valueFilter = makeBetweenFilter(
        call.inputs()[1], call.inputs()[2], evaluator, negated);
  } else if (call.name() == "in") {
    valueFilter = makeInFilter(call.inputs()[1], evaluator, negated);
  } else if (call.name() == "like") {
    // Only handle non-negated prefix LIKE patterns for row group pruning.
    // 3-arg LIKE with custom ESCAPE is not supported.
    if (negated || call.inputs().size() != 2) {
      return std::nullopt;
    }
    auto patternConst = toConstant(call.inputs()[1], evaluator);
    if (!patternConst || patternConst->typeKind() != TypeKind::VARCHAR) {
      return std::nullopt;
    }
    auto patternStr =
        std::string(singleValue<StringView>(patternConst));
    auto prefix = extractLikePrefix(patternStr);
    if (prefix.empty()) {
      return std::nullopt;
    }
    valueFilter = makeBytesRangeFromPrefix(prefix);
  } else if (
      call.name() == "starts_with" || call.name() == "startswith") {
    if (negated) {
      return std::nullopt;
    }
    if (call.inputs().size() < 2) {
      return std::nullopt;
    }
    auto prefixConst = toConstant(call.inputs()[1], evaluator);
    if (!prefixConst || prefixConst->typeKind() != TypeKind::VARCHAR) {
      return std::nullopt;
    }
    auto prefix =
        std::string(singleValue<StringView>(prefixConst));
    if (prefix.empty()) {
      return std::nullopt;
    }
    valueFilter = makeBytesRangeFromPrefix(prefix);
  } else {
    return std::nullopt;
  }

  if (!valueFilter) {
    return std::nullopt;
  }

  // Wrap the filter based on the left side classification.
  switch (leftKind) {
    case LeftSideKind::kSubfield:
      return std::make_pair(std::move(subfield), std::move(valueFilter));

    case LeftSideKind::kMapSubscript: {
      // Extract the key constant from the subscript call.
      auto keyConstant =
          toConstant(subscriptCall->inputs()[1], evaluator);
      if (!keyConstant) {
        return std::nullopt;
      }
      auto sharedValueFilter =
          std::shared_ptr<const common::Filter>(std::move(valueFilter));
      std::unique_ptr<common::Filter> mapFilter;
      switch (keyConstant->typeKind()) {
        case TypeKind::VARCHAR: {
          auto key = std::string(singleValue<StringView>(keyConstant));
          auto keyFilter = std::make_shared<common::BytesValues>(
              std::vector<std::string>{key}, false);
          mapFilter = common::createMapSubscriptFilter(
              key, std::move(sharedValueFilter), std::move(keyFilter));
          break;
        }
        case TypeKind::TINYINT: {
          int64_t key = singleValue<int8_t>(keyConstant);
          auto keyFilter =
              std::make_shared<common::BigintRange>(key, key, false);
          mapFilter = common::createMapSubscriptFilter(
              key, std::move(sharedValueFilter), std::move(keyFilter));
          break;
        }
        case TypeKind::SMALLINT: {
          int64_t key = singleValue<int16_t>(keyConstant);
          auto keyFilter =
              std::make_shared<common::BigintRange>(key, key, false);
          mapFilter = common::createMapSubscriptFilter(
              key, std::move(sharedValueFilter), std::move(keyFilter));
          break;
        }
        case TypeKind::INTEGER: {
          int64_t key = singleValue<int32_t>(keyConstant);
          auto keyFilter =
              std::make_shared<common::BigintRange>(key, key, false);
          mapFilter = common::createMapSubscriptFilter(
              key, std::move(sharedValueFilter), std::move(keyFilter));
          break;
        }
        case TypeKind::BIGINT: {
          int64_t key = singleValue<int64_t>(keyConstant);
          auto keyFilter =
              std::make_shared<common::BigintRange>(key, key, false);
          mapFilter = common::createMapSubscriptFilter(
              key, std::move(sharedValueFilter), std::move(keyFilter));
          break;
        }
        default:
          return std::nullopt;
      }
      return std::make_pair(std::move(subfield), std::move(mapFilter));
    }

    case LeftSideKind::kCast: {
      auto sourceType = castExpr->inputs()[0]->type();
      auto targetType = castExpr->type();
      auto sharedInnerFilter =
          std::shared_ptr<const common::Filter>(std::move(valueFilter));
      auto castFilter = common::createCastFilter(
          sourceType, targetType, sharedInnerFilter);
      if (!castFilter) {
        return std::nullopt;
      }
      return std::make_pair(std::move(subfield), std::move(castFilter));
    }

    default:
      return std::nullopt;
  }
}

} // namespace bytedance::bolt::exec
