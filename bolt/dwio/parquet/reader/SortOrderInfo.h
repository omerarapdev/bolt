/*
 * Copyright (c) ByteDance Ltd. and/or its affiliates.
 * SPDX-License-Identifier: Apache-2.0
 */

#pragma once

#include "bolt/common/base/SortOrderMetadata.h"
#include "bolt/dwio/parquet/reader/Metadata.h"

namespace bytedance::bolt::parquet {

/// Examine all row groups in a parquet file and return the consistent sort
/// order if all row groups have identical sorting_columns metadata.
/// Returns empty vector if row groups have inconsistent or missing sort info.
inline std::vector<SortColumnInfo> getFileSortOrder(
    const FileMetaDataPtr& fileMetaData) {
  const int numRowGroups = fileMetaData.numRowGroups();
  if (numRowGroups == 0) {
    return {};
  }

  auto firstSortOrder = fileMetaData.rowGroup(0).sortingColumns();
  if (firstSortOrder.empty()) {
    return {};
  }

  // All row groups must have the same sorting_columns.
  for (int i = 1; i < numRowGroups; ++i) {
    auto sortOrder = fileMetaData.rowGroup(i).sortingColumns();
    if (sortOrder.size() != firstSortOrder.size()) {
      return {};
    }
    for (size_t j = 0; j < sortOrder.size(); ++j) {
      if (!(sortOrder[j] == firstSortOrder[j])) {
        return {};
      }
    }
  }

  return firstSortOrder;
}

} // namespace bytedance::bolt::parquet
