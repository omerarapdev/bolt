/*
 * Copyright (c) ByteDance Ltd. and/or its affiliates.
 * SPDX-License-Identifier: Apache-2.0
 */

#pragma once

#include <cstdint>
#include <optional>
#include <vector>

namespace bytedance::bolt {

/// Represents one column's sort specification within a RowVector.
struct SortColumnInfo {
  /// Index into RowVector's children (column position).
  uint32_t columnIndex;

  /// True if this column is sorted in ascending order.
  bool ascending;

  /// True if nulls come before non-null values.
  bool nullsFirst;

  bool operator==(const SortColumnInfo& other) const {
    return columnIndex == other.columnIndex &&
        ascending == other.ascending && nullsFirst == other.nullsFirst;
  }

  bool operator!=(const SortColumnInfo& other) const {
    return !(*this == other);
  }
};

/// Describes the sort order guarantee attached to a RowVector.
///
/// This metadata flows with data between operators. Producers (e.g., TableScan
/// reading sorted parquet files) set it, intermediate operators (Filter,
/// Project) propagate or clear it, and consumers (OrderBy, TopN, Window,
/// Aggregation) check it to skip or simplify their work.
struct SortOrderMetadata {
  /// The scope of the sort guarantee.
  enum class Scope {
    /// The entire dataset is sorted across all batches. For example, a parquet
    /// file where all row groups are globally sorted. OrderBy can be fully
    /// eliminated.
    kGlobal,

    /// Each individual batch is sorted, but there is no cross-batch ordering
    /// guarantee. For example, a parquet file where each row group is sorted
    /// independently. A merge across batches can produce globally sorted output.
    kLocal,
  };

  /// Sort key columns in priority order (first key is primary sort).
  std::vector<SortColumnInfo> sortKeys;

  /// The scope of the sort guarantee.
  Scope scope;

  bool operator==(const SortOrderMetadata& other) const {
    return scope == other.scope && sortKeys == other.sortKeys;
  }

  bool operator!=(const SortOrderMetadata& other) const {
    return !(*this == other);
  }

  /// Returns true if this sort order satisfies the given required sort keys.
  /// The metadata's sort keys must be a prefix-or-equal match of the required
  /// keys (same columns, same direction, same nulls ordering).
  bool satisfies(const std::vector<SortColumnInfo>& requiredKeys) const {
    if (requiredKeys.size() > sortKeys.size()) {
      return false;
    }
    for (size_t i = 0; i < requiredKeys.size(); ++i) {
      if (sortKeys[i] != requiredKeys[i]) {
        return false;
      }
    }
    return true;
  }
};

} // namespace bytedance::bolt
