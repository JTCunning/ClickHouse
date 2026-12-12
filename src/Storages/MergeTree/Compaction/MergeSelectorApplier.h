#pragma once

#include <Storages/MergeTree/Compaction/MergeSelectors/TTLMergeSelector.h>
#include <Storages/MergeTree/Compaction/MergePredicates/IMergePredicate.h>
#include <Storages/MergeTree/Compaction/PartProperties.h>
#include <Storages/MergeTree/Compaction/PartitionStatistics.h>
#include <Storages/MergeTree/MergeTreePartition.h>
#include <Storages/MergeTree/MergeType.h>
#include <Storages/StorageInMemoryMetadata.h>

#include <optional>

namespace DB
{

struct MergeTreeSettings;
using MergeTreeSettingsPtr = std::shared_ptr<const MergeTreeSettings>;

struct MergeSelectorChoice
{
    PartsRange range;
    PartsRange range_patches;
    MergeType merge_type{};
    MergeCoverage merge_coverage = MergeCoverage::PartitionSegment;
    std::optional<MergeTreePartition> target_partition;
    String target_partition_id;
    std::optional<UInt8> target_tier;
    String target_tier_column_name;

    MergeSelectorChoice() = default;
    MergeSelectorChoice(
        PartsRange range_,
        PartsRange range_patches_,
        MergeType merge_type_,
        MergeCoverage merge_coverage_ = MergeCoverage::PartitionSegment)
        : range(std::move(range_))
        , range_patches(std::move(range_patches_))
        , merge_type(merge_type_)
        , merge_coverage(merge_coverage_)
    {
    }
};
using MergeSelectorChoices = std::vector<MergeSelectorChoice>;

class MergeSelectorApplier
{
public:
    const std::vector<MergeConstraint> merge_constraints;
    const bool merge_with_ttl_allowed = false;
    const bool aggressive = false;
    const IMergeSelector::RangeFilter range_filter = nullptr;
    const StorageID storage_id;

    MergeSelectorApplier(
        std::vector<MergeConstraint> && merge_constraints_,
        bool merge_with_ttl_allowed_,
        bool aggressive_,
        IMergeSelector::RangeFilter range_filter_,
        StorageID storage_id_);

    MergeSelectorChoices chooseMergesFrom(
        const PartsRanges & ranges,
        const PartitionsStatistics & partitions_stats,
        const IMergePredicate & predicate,
        const StorageMetadataPtr & metadata_snapshot,
        const MergeTreeSettingsPtr & merge_tree_settings,
        bool can_use_ttl_merges,
        time_t current_time) const;
};

}
