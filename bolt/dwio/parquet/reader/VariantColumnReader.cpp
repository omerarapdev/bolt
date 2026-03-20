/*
 * Copyright (c) ByteDance Ltd. and/or its affiliates.
 * SPDX-License-Identifier: Apache-2.0
 */

#include "bolt/dwio/parquet/reader/VariantColumnReader.h"
#include "bolt/common/base/BitUtil.h"
#include "bolt/functions/sparksql/VariantEncoding.h"
#include "bolt/vector/VariantVector.h"

namespace bytedance::bolt::parquet {

VariantColumnReader::VariantColumnReader(
    const dwio::common::ColumnReaderOptions& columnReaderOptions,
    const std::shared_ptr<const dwio::common::TypeWithId>& requestedType,
    const std::shared_ptr<const dwio::common::TypeWithId>& fileType,
    ParquetParams& params,
    common::ScanSpec& scanSpec,
    memory::MemoryPool& pool)
    : StructColumnReader(
          columnReaderOptions,
          requestedType,
          fileType,
          params,
          scanSpec,
          pool) {
  BOLT_CHECK(fileType->type()->isVariant());
}

void VariantColumnReader::getValues(const RowSet& rows, VectorPtr* result) {
  // If the requested type is not VARIANT, fallback to standard struct reading.
  if (!requestedType_->type()->isVariant()) {
    StructColumnReader::getValues(rows, result);
    return;
  }

  // Ensure result is a VariantVector
  if (!*result || !(*result)->type()->isVariant() ||
      (*result).use_count() > 1) {
    *result = VariantVector::create(
        &memoryPool_, requestedType_->type(), rows.size());
  }

  auto* variantVector = static_cast<VariantVector*>(result->get());
  variantVector->resize(rows.size());

  // Copy-paste logic from SelectiveStructColumnReaderBase::getValues
  // but specialized for VariantVector.

  if (!rows.size()) {
    resetWhenFilterAll();
    return;
  }

  if (nullsInReadRange_) {
    auto readerNulls = nullsInReadRange_->as<uint64_t>();
    auto* nulls =
        variantVector->mutableNulls(rows.size())->asMutable<uint64_t>();
    for (size_t i = 0; i < rows.size(); ++i) {
      bits::setBit(nulls, i, bits::isBitSet(readerNulls, rows[i]));
    }
  } else {
    variantVector->clearNulls(0, rows.size());
  }

  auto* valueSpec = scanSpec_->childByName("value");
  auto* metadataSpec = scanSpec_->childByName("metadata");
  auto valueChild = valueSpec ? valueSpec->subscript() : 0;
  auto metadataChild = metadataSpec ? metadataSpec->subscript() : 1;
  BOLT_CHECK_GE(valueChild, 0);
  BOLT_CHECK_GE(metadataChild, 0);
  BOLT_CHECK_LT(valueChild, children_.size());
  BOLT_CHECK_LT(metadataChild, children_.size());

  auto& valueResult = variantVector->childAt(0);
  children_[valueChild]->getValues(rows, &valueResult);
  auto& metadataResult = variantVector->childAt(1);
  children_[metadataChild]->getValues(rows, &metadataResult);

  for (size_t i = 0; i < rows.size(); ++i) {
    if (variantVector->isNullAt(i)) {
      continue;
    }
    auto sample = variantVector->valueAt(i);
    const bool metaLooksLikeDict = bytedance::bolt::functions::sparksql::
        variant::SparkVariantReader::isValidDictionaryBlob(sample.metadata);
    const bool valueLooksLikeDict = bytedance::bolt::functions::sparksql::
        variant::SparkVariantReader::isValidDictionaryBlob(sample.value);

    // If ScanSpec ordering doesn't match file ordering, we may end up reading
    // metadata into the value child (or vice versa). Try to detect and fix it
    // using the dictionary blob layout.
    if (!metaLooksLikeDict && valueLooksLikeDict) {
      std::swap(variantVector->valueVector(), variantVector->metadataVector());
    }
    break;
  }
}

} // namespace bytedance::bolt::parquet
