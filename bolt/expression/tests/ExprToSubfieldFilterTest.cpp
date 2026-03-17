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
#include <gtest/gtest.h>
#include "bolt/expression/Expr.h"
#include "bolt/functions/prestosql/registration/RegistrationFunctions.h"
#include "bolt/parse/Expressions.h"
#include "bolt/parse/ExpressionsParser.h"
#include "bolt/parse/TypeResolver.h"
#include "bolt/type/filter/MapSubscriptFilter.h"
#include "bolt/type/filter/Cast.h"

using bytedance::bolt::common::Subfield;

namespace bytedance::bolt::exec {
namespace {
void validateSubfield(
    const Subfield& subfield,
    const std::vector<std::string>& expectedPath) {
  ASSERT_EQ(subfield.path().size(), expectedPath.size());
  for (int i = 0; i < expectedPath.size(); ++i) {
    ASSERT_TRUE(subfield.path()[i]);
    ASSERT_EQ(*subfield.path()[i], Subfield::NestedField(expectedPath[i]));
  }
}

class ExprToSubfieldFilterTest : public testing::Test {
 public:
  static void SetUpTestSuite() {
    functions::prestosql::registerAllScalarFunctions();
    parse::registerTypeResolver();
    memory::MemoryManager::testingSetInstance(memory::MemoryManager::Options{});
  }

  core::TypedExprPtr parseExpr(
      const std::string& expr,
      const RowTypePtr& type) {
    return core::Expressions::inferTypes(
        parse::parseExpr(expr, {}), type, pool_.get());
  }

  core::CallTypedExprPtr parseCallExpr(
      const std::string& expr,
      const RowTypePtr& type) {
    auto call = std::dynamic_pointer_cast<const core::CallTypedExpr>(
        parseExpr(expr, type));
    BOLT_CHECK_NOT_NULL(call);
    return call;
  }

  core::ExpressionEvaluator* evaluator() {
    return &evaluator_;
  }

  std::pair<common::Subfield, std::unique_ptr<common::Filter>>
  leafCallToSubfieldFilter(const core::CallTypedExprPtr& call) {
    if (auto result =
            ExprToSubfieldFilterParser::getInstance()->leafCallToSubfieldFilter(
                *call, evaluator())) {
      return std::move(result.value());
    }

    return std::make_pair(common::Subfield(), nullptr);
  }

 private:
  std::shared_ptr<memory::MemoryPool> pool_ =
      memory::memoryManager()->addLeafPool();
  std::shared_ptr<core::QueryCtx> queryCtx_{core::QueryCtx::create()};
  SimpleExpressionEvaluator evaluator_{queryCtx_.get(), pool_.get()};
};

TEST_F(ExprToSubfieldFilterTest, eq) {
  auto call = parseCallExpr("a = 42", ROW({{"a", BIGINT()}}));
  auto [subfield, filter] = leafCallToSubfieldFilter(call);

  ASSERT_TRUE(filter);
  validateSubfield(subfield, {"a"});
  auto bigintRange = dynamic_cast<common::BigintRange*>(filter.get());
  ASSERT_TRUE(bigintRange);
  ASSERT_EQ(bigintRange->lower(), 42);
  ASSERT_EQ(bigintRange->upper(), 42);
  ASSERT_FALSE(bigintRange->testNull());
}

TEST_F(ExprToSubfieldFilterTest, eqExpr) {
  auto call = parseCallExpr("a = 21 * 2", ROW({{"a", BIGINT()}}));
  auto [subfield, filter] = leafCallToSubfieldFilter(call);

  ASSERT_TRUE(filter);
  validateSubfield(subfield, {"a"});
  auto bigintRange = dynamic_cast<common::BigintRange*>(filter.get());
  ASSERT_TRUE(bigintRange);
  ASSERT_EQ(bigintRange->lower(), 42);
  ASSERT_EQ(bigintRange->upper(), 42);
  ASSERT_FALSE(bigintRange->testNull());
}

TEST_F(ExprToSubfieldFilterTest, eqSubfield) {
  auto call = parseCallExpr("a.b = 42", ROW({{"a", ROW({{"b", BIGINT()}})}}));
  auto [subfield, filter] = leafCallToSubfieldFilter(call);

  ASSERT_TRUE(filter);
  validateSubfield(subfield, {"a", "b"});
  auto bigintRange = dynamic_cast<common::BigintRange*>(filter.get());
  ASSERT_TRUE(bigintRange);
  ASSERT_EQ(bigintRange->lower(), 42);
  ASSERT_EQ(bigintRange->upper(), 42);
  ASSERT_FALSE(bigintRange->testNull());
}

TEST_F(ExprToSubfieldFilterTest, neq) {
  auto call = parseCallExpr("a <> 42", ROW({{"a", BIGINT()}}));
  auto [subfield, filter] = leafCallToSubfieldFilter(call);

  ASSERT_TRUE(filter);
  validateSubfield(subfield, {"a"});
  ASSERT_TRUE(filter->testInt64(41));
  ASSERT_FALSE(filter->testInt64(42));
  ASSERT_TRUE(filter->testInt64(43));
}

TEST_F(ExprToSubfieldFilterTest, lte) {
  auto call = parseCallExpr("a <= 42", ROW({{"a", BIGINT()}}));
  auto [subfield, filter] = leafCallToSubfieldFilter(call);

  ASSERT_TRUE(filter);
  validateSubfield(subfield, {"a"});
  ASSERT_TRUE(filter->testInt64(41));
  ASSERT_TRUE(filter->testInt64(42));
  ASSERT_FALSE(filter->testInt64(43));
}

TEST_F(ExprToSubfieldFilterTest, lt) {
  auto call = parseCallExpr("a < 42", ROW({{"a", BIGINT()}}));
  auto [subfield, filter] = leafCallToSubfieldFilter(call);

  ASSERT_TRUE(filter);
  validateSubfield(subfield, {"a"});
  ASSERT_TRUE(filter->testInt64(41));
  ASSERT_FALSE(filter->testInt64(42));
  ASSERT_FALSE(filter->testInt64(43));
}

TEST_F(ExprToSubfieldFilterTest, gte) {
  auto call = parseCallExpr("a >= 42", ROW({{"a", BIGINT()}}));
  auto [subfield, filter] = leafCallToSubfieldFilter(call);

  ASSERT_TRUE(filter);
  validateSubfield(subfield, {"a"});
  ASSERT_FALSE(filter->testInt64(41));
  ASSERT_TRUE(filter->testInt64(42));
  ASSERT_TRUE(filter->testInt64(43));
}

TEST_F(ExprToSubfieldFilterTest, gt) {
  auto call = parseCallExpr("a > 42", ROW({{"a", BIGINT()}}));
  auto [subfield, filter] = leafCallToSubfieldFilter(call);

  ASSERT_TRUE(filter);
  validateSubfield(subfield, {"a"});
  ASSERT_FALSE(filter->testInt64(41));
  ASSERT_FALSE(filter->testInt64(42));
  ASSERT_TRUE(filter->testInt64(43));
}

TEST_F(ExprToSubfieldFilterTest, between) {
  auto call = parseCallExpr("a between 40 and 42", ROW({{"a", BIGINT()}}));
  auto [subfield, filter] = leafCallToSubfieldFilter(call);

  ASSERT_TRUE(filter);
  validateSubfield(subfield, {"a"});
  for (int i = 39; i <= 43; ++i) {
    ASSERT_EQ(filter->testInt64(i), 40 <= i && i <= 42);
  }
}

TEST_F(ExprToSubfieldFilterTest, in) {
  auto call = parseCallExpr("a in (40, 42)", ROW({{"a", BIGINT()}}));
  auto [subfield, filter] = leafCallToSubfieldFilter(call);

  ASSERT_TRUE(filter);
  validateSubfield(subfield, {"a"});
  for (int i = 39; i <= 43; ++i) {
    ASSERT_EQ(filter->testInt64(i), i == 40 || i == 42);
  }
}

TEST_F(ExprToSubfieldFilterTest, isNull) {
  auto call = parseCallExpr("a is null", ROW({{"a", BIGINT()}}));
  auto [subfield, filter] = leafCallToSubfieldFilter(call);

  ASSERT_TRUE(filter);
  validateSubfield(subfield, {"a"});
  ASSERT_FALSE(filter->testInt64(0));
  ASSERT_FALSE(filter->testInt64(42));
  ASSERT_TRUE(filter->testNull());
}

TEST_F(ExprToSubfieldFilterTest, like) {
  // Prefix LIKE pattern: should produce a BytesRange filter.
  auto call = parseCallExpr("a like 'foo%'", ROW({{"a", VARCHAR()}}));
  auto [subfield, filter] = leafCallToSubfieldFilter(call);

  ASSERT_TRUE(filter);
  auto* bytesRange = dynamic_cast<common::BytesRange*>(filter.get());
  ASSERT_NE(bytesRange, nullptr);
  EXPECT_FALSE(bytesRange->isLowerUnbounded());
  EXPECT_FALSE(bytesRange->lowerExclusive());
  EXPECT_EQ(bytesRange->lower(), "foo");
  EXPECT_FALSE(bytesRange->isUpperUnbounded());
  EXPECT_TRUE(bytesRange->upperExclusive());
  EXPECT_EQ(bytesRange->upper(), "fop"); // 'o' + 1 = 'p'
}

TEST_F(ExprToSubfieldFilterTest, likeNonPrefix) {
  // Non-prefix LIKE pattern: should NOT produce a filter.
  auto call = parseCallExpr("a like '%foo%'", ROW({{"a", VARCHAR()}}));
  auto [subfield, filter] = leafCallToSubfieldFilter(call);
  ASSERT_FALSE(filter);
}

TEST_F(ExprToSubfieldFilterTest, likeWithUnderscore) {
  // Pattern with underscore wildcard: should NOT produce a filter.
  auto call = parseCallExpr("a like '_foo%'", ROW({{"a", VARCHAR()}}));
  auto [subfield, filter] = leafCallToSubfieldFilter(call);
  ASSERT_FALSE(filter);
}

TEST_F(ExprToSubfieldFilterTest, likeExactMatch) {
  // Exact match (no %): should NOT produce a filter.
  auto call = parseCallExpr("a like 'foo'", ROW({{"a", VARCHAR()}}));
  auto [subfield, filter] = leafCallToSubfieldFilter(call);
  ASSERT_FALSE(filter);
}

TEST_F(ExprToSubfieldFilterTest, nonConstant) {
  auto call =
      parseCallExpr("a = b + 1", ROW({{"a", BIGINT()}, {"b", BIGINT()}}));
  auto [subfield, filter] = leafCallToSubfieldFilter(call);

  ASSERT_FALSE(filter);
}

TEST_F(ExprToSubfieldFilterTest, userError) {
  auto call = parseCallExpr("a = 1 / 0", ROW({{"a", BIGINT()}}));
  auto [subfield, filter] = leafCallToSubfieldFilter(call);

  ASSERT_FALSE(filter);
}

TEST_F(ExprToSubfieldFilterTest, dereferenceWithEmptyField) {
  auto call = std::make_shared<core::CallTypedExpr>(
      BOOLEAN(),
      "is_null",
      std::make_shared<core::DereferenceTypedExpr>(
          REAL(),
          std::make_shared<core::FieldAccessTypedExpr>(
              ROW({{"", DOUBLE()}, {"", REAL()}, {"", BIGINT()}}),
              std::make_shared<core::InputTypedExpr>(ROW(
                  {{"c0",
                    ROW({{"", DOUBLE()}, {"", REAL()}, {"", BIGINT()}})}})),
              "c0"),
          1));
  auto [subfield, filter] = leafCallToSubfieldFilter(call);

  ASSERT_FALSE(filter);
}

// ---------- Map subscript filter pushdown tests ----------

TEST_F(ExprToSubfieldFilterTest, mapSubscriptLt) {
  auto call = parseCallExpr(
      "element_at(b, 'price') < 10",
      ROW({{"b", MAP(VARCHAR(), BIGINT())}}));
  auto [subfield, filter] = leafCallToSubfieldFilter(call);

  ASSERT_TRUE(filter);
  validateSubfield(subfield, {"b"});
  ASSERT_EQ(filter->kind(), common::FilterKind::kMapSubscript);
  auto* mapFilter = dynamic_cast<common::MapSubscriptFilter*>(filter.get());
  ASSERT_TRUE(mapFilter);
  ASSERT_TRUE(mapFilter->isStringKey());
  ASSERT_EQ(mapFilter->stringKey(), "price");
  auto* valueFilter = mapFilter->valueFilter();
  ASSERT_TRUE(valueFilter);
  ASSERT_TRUE(valueFilter->testInt64(9));
  ASSERT_FALSE(valueFilter->testInt64(10));
}

TEST_F(ExprToSubfieldFilterTest, mapSubscriptEq) {
  auto call = parseCallExpr(
      "element_at(b, 'price') = 42",
      ROW({{"b", MAP(VARCHAR(), BIGINT())}}));
  auto [subfield, filter] = leafCallToSubfieldFilter(call);

  ASSERT_TRUE(filter);
  validateSubfield(subfield, {"b"});
  ASSERT_EQ(filter->kind(), common::FilterKind::kMapSubscript);
  auto* mapFilter = dynamic_cast<common::MapSubscriptFilter*>(filter.get());
  ASSERT_TRUE(mapFilter);
  ASSERT_TRUE(mapFilter->isStringKey());
  ASSERT_EQ(mapFilter->stringKey(), "price");
  auto* valueFilter = mapFilter->valueFilter();
  ASSERT_TRUE(valueFilter);
  ASSERT_TRUE(valueFilter->testInt64(42));
  ASSERT_FALSE(valueFilter->testInt64(41));
  ASSERT_FALSE(valueFilter->testInt64(43));
}

TEST_F(ExprToSubfieldFilterTest, mapSubscriptGt) {
  auto call = parseCallExpr(
      "element_at(b, 'score') > 5",
      ROW({{"b", MAP(VARCHAR(), BIGINT())}}));
  auto [subfield, filter] = leafCallToSubfieldFilter(call);

  ASSERT_TRUE(filter);
  validateSubfield(subfield, {"b"});
  ASSERT_EQ(filter->kind(), common::FilterKind::kMapSubscript);
  auto* mapFilter = dynamic_cast<common::MapSubscriptFilter*>(filter.get());
  ASSERT_TRUE(mapFilter);
  ASSERT_TRUE(mapFilter->isStringKey());
  ASSERT_EQ(mapFilter->stringKey(), "score");
  auto* valueFilter = mapFilter->valueFilter();
  ASSERT_TRUE(valueFilter);
  ASSERT_FALSE(valueFilter->testInt64(5));
  ASSERT_TRUE(valueFilter->testInt64(6));
}

TEST_F(ExprToSubfieldFilterTest, mapSubscriptGte) {
  auto call = parseCallExpr(
      "element_at(b, 'k') >= 10",
      ROW({{"b", MAP(VARCHAR(), BIGINT())}}));
  auto [subfield, filter] = leafCallToSubfieldFilter(call);

  ASSERT_TRUE(filter);
  validateSubfield(subfield, {"b"});
  ASSERT_EQ(filter->kind(), common::FilterKind::kMapSubscript);
  auto* mapFilter = dynamic_cast<common::MapSubscriptFilter*>(filter.get());
  ASSERT_TRUE(mapFilter);
  auto* valueFilter = mapFilter->valueFilter();
  ASSERT_TRUE(valueFilter);
  ASSERT_FALSE(valueFilter->testInt64(9));
  ASSERT_TRUE(valueFilter->testInt64(10));
  ASSERT_TRUE(valueFilter->testInt64(11));
}

TEST_F(ExprToSubfieldFilterTest, mapSubscriptLte) {
  auto call = parseCallExpr(
      "element_at(b, 'k') <= 10",
      ROW({{"b", MAP(VARCHAR(), BIGINT())}}));
  auto [subfield, filter] = leafCallToSubfieldFilter(call);

  ASSERT_TRUE(filter);
  validateSubfield(subfield, {"b"});
  ASSERT_EQ(filter->kind(), common::FilterKind::kMapSubscript);
  auto* mapFilter = dynamic_cast<common::MapSubscriptFilter*>(filter.get());
  ASSERT_TRUE(mapFilter);
  auto* valueFilter = mapFilter->valueFilter();
  ASSERT_TRUE(valueFilter);
  ASSERT_TRUE(valueFilter->testInt64(10));
  ASSERT_FALSE(valueFilter->testInt64(11));
}

TEST_F(ExprToSubfieldFilterTest, mapSubscriptNeq) {
  auto call = parseCallExpr(
      "element_at(b, 'k') <> 42",
      ROW({{"b", MAP(VARCHAR(), BIGINT())}}));
  auto [subfield, filter] = leafCallToSubfieldFilter(call);

  ASSERT_TRUE(filter);
  validateSubfield(subfield, {"b"});
  ASSERT_EQ(filter->kind(), common::FilterKind::kMapSubscript);
  auto* mapFilter = dynamic_cast<common::MapSubscriptFilter*>(filter.get());
  ASSERT_TRUE(mapFilter);
  auto* valueFilter = mapFilter->valueFilter();
  ASSERT_TRUE(valueFilter);
  ASSERT_TRUE(valueFilter->testInt64(41));
  ASSERT_FALSE(valueFilter->testInt64(42));
  ASSERT_TRUE(valueFilter->testInt64(43));
}

TEST_F(ExprToSubfieldFilterTest, mapSubscriptBetween) {
  auto call = parseCallExpr(
      "element_at(b, 'k') between 5 and 10",
      ROW({{"b", MAP(VARCHAR(), BIGINT())}}));
  auto [subfield, filter] = leafCallToSubfieldFilter(call);

  ASSERT_TRUE(filter);
  validateSubfield(subfield, {"b"});
  ASSERT_EQ(filter->kind(), common::FilterKind::kMapSubscript);
  auto* mapFilter = dynamic_cast<common::MapSubscriptFilter*>(filter.get());
  ASSERT_TRUE(mapFilter);
  ASSERT_TRUE(mapFilter->isStringKey());
  ASSERT_EQ(mapFilter->stringKey(), "k");
  auto* valueFilter = mapFilter->valueFilter();
  ASSERT_TRUE(valueFilter);
  ASSERT_FALSE(valueFilter->testInt64(4));
  ASSERT_TRUE(valueFilter->testInt64(5));
  ASSERT_TRUE(valueFilter->testInt64(10));
  ASSERT_FALSE(valueFilter->testInt64(11));
}

TEST_F(ExprToSubfieldFilterTest, mapSubscriptIn) {
  auto call = parseCallExpr(
      "element_at(b, 'k') in (1, 2, 3)",
      ROW({{"b", MAP(VARCHAR(), BIGINT())}}));
  auto [subfield, filter] = leafCallToSubfieldFilter(call);

  ASSERT_TRUE(filter);
  validateSubfield(subfield, {"b"});
  ASSERT_EQ(filter->kind(), common::FilterKind::kMapSubscript);
  auto* mapFilter = dynamic_cast<common::MapSubscriptFilter*>(filter.get());
  ASSERT_TRUE(mapFilter);
  auto* valueFilter = mapFilter->valueFilter();
  ASSERT_TRUE(valueFilter);
  ASSERT_TRUE(valueFilter->testInt64(1));
  ASSERT_TRUE(valueFilter->testInt64(2));
  ASSERT_TRUE(valueFilter->testInt64(3));
  ASSERT_FALSE(valueFilter->testInt64(4));
}

TEST_F(ExprToSubfieldFilterTest, mapSubscriptIntKey) {
  auto call = parseCallExpr(
      "element_at(b, 1) < 10",
      ROW({{"b", MAP(BIGINT(), BIGINT())}}));
  auto [subfield, filter] = leafCallToSubfieldFilter(call);

  ASSERT_TRUE(filter);
  validateSubfield(subfield, {"b"});
  ASSERT_EQ(filter->kind(), common::FilterKind::kMapSubscript);
  auto* mapFilter = dynamic_cast<common::MapSubscriptFilter*>(filter.get());
  ASSERT_TRUE(mapFilter);
  ASSERT_TRUE(mapFilter->isIntKey());
  ASSERT_EQ(mapFilter->intKey(), 1);
  auto* valueFilter = mapFilter->valueFilter();
  ASSERT_TRUE(valueFilter);
  ASSERT_TRUE(valueFilter->testInt64(9));
  ASSERT_FALSE(valueFilter->testInt64(10));
}

TEST_F(ExprToSubfieldFilterTest, mapSubscriptIntKeyEq) {
  auto call = parseCallExpr(
      "element_at(b, 5) = 42",
      ROW({{"b", MAP(BIGINT(), BIGINT())}}));
  auto [subfield, filter] = leafCallToSubfieldFilter(call);

  ASSERT_TRUE(filter);
  validateSubfield(subfield, {"b"});
  ASSERT_EQ(filter->kind(), common::FilterKind::kMapSubscript);
  auto* mapFilter = dynamic_cast<common::MapSubscriptFilter*>(filter.get());
  ASSERT_TRUE(mapFilter);
  ASSERT_TRUE(mapFilter->isIntKey());
  ASSERT_EQ(mapFilter->intKey(), 5);
  auto* valueFilter = mapFilter->valueFilter();
  ASSERT_TRUE(valueFilter);
  ASSERT_TRUE(valueFilter->testInt64(42));
  ASSERT_FALSE(valueFilter->testInt64(43));
}

// Map subscript with double value type
TEST_F(ExprToSubfieldFilterTest, mapSubscriptDoubleValue) {
  auto call = parseCallExpr(
      "element_at(b, 'k') < 3.14",
      ROW({{"b", MAP(VARCHAR(), DOUBLE())}}));
  auto [subfield, filter] = leafCallToSubfieldFilter(call);

  ASSERT_TRUE(filter);
  validateSubfield(subfield, {"b"});
  ASSERT_EQ(filter->kind(), common::FilterKind::kMapSubscript);
  auto* mapFilter = dynamic_cast<common::MapSubscriptFilter*>(filter.get());
  ASSERT_TRUE(mapFilter);
  ASSERT_TRUE(mapFilter->isStringKey());
  ASSERT_EQ(mapFilter->stringKey(), "k");
  auto* valueFilter = mapFilter->valueFilter();
  ASSERT_TRUE(valueFilter);
  ASSERT_TRUE(valueFilter->testDouble(3.0));
  ASSERT_FALSE(valueFilter->testDouble(3.14));
}

// Map subscript with VARCHAR value type
TEST_F(ExprToSubfieldFilterTest, mapSubscriptStringValue) {
  auto call = parseCallExpr(
      "element_at(b, 'k') = 'hello'",
      ROW({{"b", MAP(VARCHAR(), VARCHAR())}}));
  auto [subfield, filter] = leafCallToSubfieldFilter(call);

  ASSERT_TRUE(filter);
  validateSubfield(subfield, {"b"});
  ASSERT_EQ(filter->kind(), common::FilterKind::kMapSubscript);
  auto* mapFilter = dynamic_cast<common::MapSubscriptFilter*>(filter.get());
  ASSERT_TRUE(mapFilter);
  ASSERT_TRUE(mapFilter->isStringKey());
  ASSERT_EQ(mapFilter->stringKey(), "k");
  auto* valueFilter = mapFilter->valueFilter();
  ASSERT_TRUE(valueFilter);
  ASSERT_TRUE(valueFilter->testBytes("hello", 5));
  ASSERT_FALSE(valueFilter->testBytes("world", 5));
}

// Map subscript where key is a non-constant expression should not produce
// a filter (we can only push down constant keys).
TEST_F(ExprToSubfieldFilterTest, mapSubscriptNonConstantKey) {
  auto call = parseCallExpr(
      "element_at(b, a) < 10",
      ROW({{"b", MAP(BIGINT(), BIGINT())}, {"a", BIGINT()}}));
  auto [subfield, filter] = leafCallToSubfieldFilter(call);

  ASSERT_FALSE(filter);
}

// ---------- Cast filter pushdown tests ----------

TEST_F(ExprToSubfieldFilterTest, castIntToBigintLt) {
  auto call = parseCallExpr(
      "cast(a as bigint) < 10",
      ROW({{"a", INTEGER()}}));
  auto [subfield, filter] = leafCallToSubfieldFilter(call);

  ASSERT_TRUE(filter);
  validateSubfield(subfield, {"a"});
  ASSERT_EQ(filter->kind(), common::FilterKind::kCast);
}

TEST_F(ExprToSubfieldFilterTest, castIntToBigintEq) {
  auto call = parseCallExpr(
      "cast(a as bigint) = 42",
      ROW({{"a", INTEGER()}}));
  auto [subfield, filter] = leafCallToSubfieldFilter(call);

  ASSERT_TRUE(filter);
  validateSubfield(subfield, {"a"});
  ASSERT_EQ(filter->kind(), common::FilterKind::kCast);
  // The Cast filter wraps an inner filter in the target type domain.
  // Test that it correctly tests values in the source type domain.
  ASSERT_TRUE(filter->testInt64(42));
  ASSERT_FALSE(filter->testInt64(43));
}

TEST_F(ExprToSubfieldFilterTest, castIntToBigintGt) {
  auto call = parseCallExpr(
      "cast(a as bigint) > 5",
      ROW({{"a", INTEGER()}}));
  auto [subfield, filter] = leafCallToSubfieldFilter(call);

  ASSERT_TRUE(filter);
  validateSubfield(subfield, {"a"});
  ASSERT_EQ(filter->kind(), common::FilterKind::kCast);
  ASSERT_FALSE(filter->testInt64(5));
  ASSERT_TRUE(filter->testInt64(6));
}

TEST_F(ExprToSubfieldFilterTest, castIntToBigintBetween) {
  auto call = parseCallExpr(
      "cast(a as bigint) between 5 and 10",
      ROW({{"a", INTEGER()}}));
  auto [subfield, filter] = leafCallToSubfieldFilter(call);

  ASSERT_TRUE(filter);
  validateSubfield(subfield, {"a"});
  ASSERT_EQ(filter->kind(), common::FilterKind::kCast);
  ASSERT_FALSE(filter->testInt64(4));
  ASSERT_TRUE(filter->testInt64(5));
  ASSERT_TRUE(filter->testInt64(10));
  ASSERT_FALSE(filter->testInt64(11));
}

TEST_F(ExprToSubfieldFilterTest, castDoubleToBigintLt) {
  auto call = parseCallExpr(
      "cast(a as bigint) < 10",
      ROW({{"a", DOUBLE()}}));
  auto [subfield, filter] = leafCallToSubfieldFilter(call);

  ASSERT_TRUE(filter);
  validateSubfield(subfield, {"a"});
  ASSERT_EQ(filter->kind(), common::FilterKind::kCast);
}

TEST_F(ExprToSubfieldFilterTest, castIntToDoubleLt) {
  auto call = parseCallExpr(
      "cast(a as double) < 10.5",
      ROW({{"a", INTEGER()}}));
  auto [subfield, filter] = leafCallToSubfieldFilter(call);

  ASSERT_TRUE(filter);
  validateSubfield(subfield, {"a"});
  ASSERT_EQ(filter->kind(), common::FilterKind::kCast);
}

// Row group statistics test: Cast filter should support range tests
// for row group pruning.
TEST_F(ExprToSubfieldFilterTest, castIntToBigintRangeTest) {
  auto call = parseCallExpr(
      "cast(a as bigint) < 50",
      ROW({{"a", INTEGER()}}));
  auto [subfield, filter] = leafCallToSubfieldFilter(call);

  ASSERT_TRUE(filter);
  ASSERT_EQ(filter->kind(), common::FilterKind::kCast);
  // Row group with range [1, 40] should pass (some values < 50)
  ASSERT_TRUE(filter->testInt64Range(1, 40, false));
  // Row group with range [50, 100] should not pass (no values < 50)
  ASSERT_FALSE(filter->testInt64Range(50, 100, false));
  // Row group with range [30, 60] should pass (some values < 50)
  ASSERT_TRUE(filter->testInt64Range(30, 60, false));
}

// Cast on non-column expression should not produce a filter.
TEST_F(ExprToSubfieldFilterTest, castNonColumnExpr) {
  auto call = parseCallExpr(
      "cast(a + b as bigint) < 10",
      ROW({{"a", INTEGER()}, {"b", INTEGER()}}));
  auto [subfield, filter] = leafCallToSubfieldFilter(call);

  ASSERT_FALSE(filter);
}

} // namespace
} // namespace bytedance::bolt::exec
