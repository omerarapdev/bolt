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

#include "bolt/exec/OrderBy.h"

#include "bolt/exec/OperatorUtils.h"
#include "bolt/exec/Task.h"
#include "bolt/vector/FlatVector.h"
#include "exec/OperatorMetric.h"
namespace bytedance::bolt::exec {

namespace {
CompareFlags fromSortOrderToCompareFlags(const core::SortOrder& sortOrder) {
  return {
      sortOrder.isNullsFirst(),
      sortOrder.isAscending(),
      false,
      CompareFlags::NullHandlingMode::kNullAsValue};
}
} // namespace

OrderBy::OrderBy(
    int32_t operatorId,
    DriverCtx* driverCtx,
    const std::shared_ptr<const core::OrderByNode>& orderByNode)
    : Operator(
          driverCtx,
          orderByNode->outputType(),
          operatorId,
          orderByNode->id(),
          "OrderBy",
          orderByNode->canSpill(driverCtx->queryConfig())
              ? driverCtx->makeSpillConfig(
                    operatorId,
                    driverCtx->queryConfig().rowBasedSpillMode())
              : std::nullopt) {
  maxOutputRows_ = outputBatchRows(std::nullopt);
  BOLT_CHECK(pool()->trackUsage());
  // isOutputStageSpillEnabled_ =
  //     driverCtx->queryConfig().orderBySpillInOutputStageEnabled();
  std::vector<column_index_t> sortColumnIndices;
  std::vector<CompareFlags> sortCompareFlags;
  sortColumnIndices.reserve(orderByNode->sortingKeys().size());
  sortCompareFlags.reserve(orderByNode->sortingKeys().size());
  for (int i = 0; i < orderByNode->sortingKeys().size(); ++i) {
    const auto channel =
        exprToChannel(orderByNode->sortingKeys()[i].get(), outputType_);
    BOLT_CHECK(
        channel != kConstantChannel,
        "OrderBy doesn't allow constant sorting keys");
    sortColumnIndices.push_back(channel);
    sortCompareFlags.push_back(
        fromSortOrderToCompareFlags(orderByNode->sortingOrders()[i]));
  }
  sortBuffer_ = std::make_unique<SortBuffer>(
      outputType_,
      sortColumnIndices,
      sortCompareFlags,
      pool(),
      &nonReclaimableSection_,
      spillConfig_.has_value() ? &(spillConfig_.value()) : nullptr,
      operatorCtx_->driverCtx()->queryConfig().orderBySpillMemoryThreshold(),
      operatorCtx_.get());

  this->setRuntimeMetric(
      OperatorMetricKey::kCanUsedToEstimateHashBuildPartitionNum, "true");
  this->setRuntimeMetric(
      OperatorMetricKey::kTotalRowCount, folly::to<std::string>(0));
  this->setRuntimeMetric(
      OperatorMetricKey::kHasBeenProcessedRowCount, folly::to<std::string>(0));
  // Build the required sort keys for sort elimination checks.
  for (int i = 0; i < orderByNode->sortingKeys().size(); ++i) {
    const auto channel =
        exprToChannel(orderByNode->sortingKeys()[i].get(), outputType_);
    requiredSortKeys_.push_back(SortColumnInfo{
        static_cast<uint32_t>(channel),
        orderByNode->sortingOrders()[i].isAscending(),
        orderByNode->sortingOrders()[i].isNullsFirst()});
  }

  LOG(INFO) << name() << " construct, output type: " << outputType_->toString();
}

void OrderBy::addInput(RowVectorPtr input) {
  if (!checkedSortElimination_) {
    checkSortElimination(input);
  }
  if (passThrough_) {
    passThroughBatches_.push_back(std::move(input));
    return;
  }
  if (mergeMode_) {
    mergeBatches_.push_back(std::move(input));
    return;
  }
  sortBuffer_->addInput(input);
}

void OrderBy::checkSortElimination(const RowVectorPtr& input) {
  checkedSortElimination_ = true;
  if (!input->sortOrder().has_value()) {
    return;
  }
  const auto& sortOrder = *input->sortOrder();
  if (!sortOrder.satisfies(requiredSortKeys_)) {
    return;
  }
  if (sortOrder.scope == SortOrderMetadata::Scope::kGlobal) {
    // Input is already globally sorted by the required keys — skip sorting.
    passThrough_ = true;
    sortBuffer_.reset();
  } else if (sortOrder.scope == SortOrderMetadata::Scope::kLocal) {
    // Each batch is sorted individually — use merge instead of full sort.
    mergeMode_ = true;
    sortBuffer_.reset();
  }
}

void OrderBy::reclaim(
    uint64_t targetBytes,
    memory::MemoryReclaimer::Stats& stats) {
  BOLT_CHECK(canReclaim());
  BOLT_CHECK(!nonReclaimableSection_);

  // TODO: support fine-grain disk spilling based on 'targetBytes' after
  // having row container memory compaction support later.
  sortBuffer_->spill();

  // Release the minimum reserved memory.
  pool()->release();
}

void OrderBy::noMoreInput() {
  Operator::noMoreInput();
  if (passThrough_ || mergeMode_) {
    return;
  }
  sortBuffer_->noMoreInput();
  maxOutputRows_ = outputBatchRows(sortBuffer_->estimateOutputRowSize());
  recordSpillStats();
}

RowVectorPtr OrderBy::getOutput() {
  if (finished_ || !noMoreInput_) {
    return nullptr;
  }

  if (passThrough_) {
    if (passThroughBatches_.empty()) {
      finished_ = true;
      return nullptr;
    }
    auto output = std::move(passThroughBatches_.front());
    passThroughBatches_.pop_front();
    if (passThroughBatches_.empty()) {
      finished_ = true;
    }
    return output;
  }

  if (mergeMode_) {
    return getMergedOutput();
  }

  // When the OrderBy operator has no more output, the sortbuffer memory is
  // cleaned up immediately, without waiting until operator::close() is called.
  // This reduces the peak memory usage of the Pipeline.
  // Immediate cleanup is safe because the data is deep-copied into the output.
  auto guard = folly::makeGuard([&]() {
    if (finished_) {
      sortBuffer_.reset();
    }
  });

  RowVectorPtr output = sortBuffer_->getOutput(maxOutputRows_);
  finished_ = (output == nullptr);
  if (finished_) {
    recordSpillReadStats();
    recordSortStats();
  }

  this->setRuntimeMetric(
      OperatorMetricKey::kTotalRowCount,
      folly::to<std::string>(sortBuffer_->numInputRows()));
  this->setRuntimeMetric(
      OperatorMetricKey::kHasBeenProcessedRowCount,
      folly::to<std::string>(sortBuffer_->numOutputRows()));

  return output;
}

RowVectorPtr OrderBy::getMergedOutput() {
  if (!mergeInitialized_) {
    mergeInitialized_ = true;
    mergeCursors_.resize(mergeBatches_.size(), 0);
    // Remove empty batches.
    for (int i = static_cast<int>(mergeBatches_.size()) - 1; i >= 0; --i) {
      if (mergeBatches_[i]->size() == 0) {
        mergeBatches_.erase(mergeBatches_.begin() + i);
        mergeCursors_.erase(mergeCursors_.begin() + i);
      }
    }
  }

  // Check if all batches are exhausted.
  bool allDone = true;
  for (size_t i = 0; i < mergeBatches_.size(); ++i) {
    if (mergeCursors_[i] < mergeBatches_[i]->size()) {
      allDone = false;
      break;
    }
  }
  if (allDone) {
    finished_ = true;
    mergeBatches_.clear();
    return nullptr;
  }

  // Build compare flags for the sort key columns.
  std::vector<CompareFlags> compareFlags;
  compareFlags.reserve(requiredSortKeys_.size());
  for (const auto& key : requiredSortKeys_) {
    compareFlags.push_back(CompareFlags{
        key.nullsFirst,
        key.ascending,
        false,
        CompareFlags::NullHandlingMode::kNullAsValue});
  }

  // K-way merge: pick rows in sorted order across batches.
  // Build an output batch of up to maxOutputRows_ rows.
  const auto outputRows = maxOutputRows_;
  std::vector<std::pair<size_t, vector_size_t>> mergedIndices;
  mergedIndices.reserve(outputRows);

  for (uint32_t r = 0; r < outputRows; ++r) {
    // Find the batch with the smallest current element.
    int bestBatch = -1;
    for (size_t i = 0; i < mergeBatches_.size(); ++i) {
      if (mergeCursors_[i] >= mergeBatches_[i]->size()) {
        continue;
      }
      if (bestBatch == -1) {
        bestBatch = static_cast<int>(i);
        continue;
      }
      // Compare current row of batch i vs current row of bestBatch
      // across all sort key columns.
      bool iIsBetter = false;
      for (size_t k = 0; k < requiredSortKeys_.size(); ++k) {
        auto colIdx = requiredSortKeys_[k].columnIndex;
        auto cmp = mergeBatches_[i]
                        ->childAt(colIdx)
                        ->compare(
                            mergeBatches_[bestBatch]->childAt(colIdx).get(),
                            mergeCursors_[i],
                            mergeCursors_[bestBatch],
                            compareFlags[k]);
        if (cmp.has_value() && cmp.value() < 0) {
          iIsBetter = true;
          break;
        }
        if (cmp.has_value() && cmp.value() > 0) {
          break;
        }
        // Equal on this key, continue to next key.
      }
      if (iIsBetter) {
        bestBatch = static_cast<int>(i);
      }
    }
    if (bestBatch == -1) {
      break;
    }
    mergedIndices.emplace_back(bestBatch, mergeCursors_[bestBatch]);
    ++mergeCursors_[bestBatch];
  }

  if (mergedIndices.empty()) {
    finished_ = true;
    mergeBatches_.clear();
    return nullptr;
  }

  // Build the output RowVector by gathering rows from the batches.
  auto numOutput = mergedIndices.size();
  std::vector<VectorPtr> outputColumns(outputType_->size());
  for (size_t col = 0; col < outputType_->size(); ++col) {
    // Create a flat vector for each output column.
    auto baseVec = BaseVector::create(outputType_->childAt(col), numOutput, pool());
    for (size_t r = 0; r < numOutput; ++r) {
      auto [batchIdx, rowIdx] = mergedIndices[r];
      baseVec->copy(mergeBatches_[batchIdx]->childAt(col).get(), r, rowIdx, 1);
    }
    outputColumns[col] = std::move(baseVec);
  }
  return std::make_shared<RowVector>(
      pool(), outputType_, nullptr, numOutput, std::move(outputColumns));
}

void OrderBy::close() {
  Operator::close();
  sortBuffer_.reset();
}

void OrderBy::recordSpillStats() {
  BOLT_CHECK_NOT_NULL(sortBuffer_);
  auto spillStats = sortBuffer_->spilledStats();
  if (spillStats.has_value()) {
    Operator::recordSpillStats(spillStats.value());
  }
}

void OrderBy::recordSpillReadStats() {
  auto spillReadStatsOr = sortBuffer_->spillReadStats();
  if (spillReadStatsOr.has_value()) {
    Operator::recordSpillReadStats(spillReadStatsOr.value());
  }
}

void OrderBy::recordSortStats() {
  auto sortStatsOr = sortBuffer_->sortStats();
  if (sortStatsOr.has_value()) {
    Operator::recordSortStats(sortStatsOr.value());
  }
}

} // namespace bytedance::bolt::exec
